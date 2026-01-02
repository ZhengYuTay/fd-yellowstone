#include "local-pragmas.h"

extern "C" {
#include "../firedancer/version.h"
#include "../../ballet/base58/fd_base58.h"
#include "../../util/log/fd_log.h"
#include "geys_filter.h"
}

#include <mutex>
#include <deque>

#include <google/protobuf/arena.h>

#include "geys_methods.hxx"

GeyserServiceImpl::GeyserServiceImpl(geys_fd_ctx_t * loop_ctx)
  : filt_(geys_get_filter(loop_ctx))
{
  geys_filter_set_service(filt_, this);
}

GeyserServiceImpl::~GeyserServiceImpl() {
}

static ::geyser::SubscribeUpdate *
getSubscribeUpdate( ::google::protobuf::Arena * arena ) {
  auto * update = ::google::protobuf::Arena::Create<::geyser::SubscribeUpdate>( arena );
  auto * cts = update->mutable_created_at();
  long wallclock = fd_log_wallclock();
  cts->set_nanos( wallclock%(long)(1e9) );
  cts->set_seconds( wallclock/(long)(1e9) );
  return update;
}

void
GeyserServiceImpl::notify(fd_replay_slot_completed_t * msg) {
  std::lock_guard<std::mutex> lk( state_mu_ );
  lastinfo_ = *msg;

  validhashes_[msg->block_hash] = msg->slot;
  validhashes_fifo_.push_back( { msg->block_hash, msg->slot } );

  /* Bound memory growth. */
  while( validhashes_fifo_.size() > 4096UL ) {
    auto const & oldest = validhashes_fifo_.front();
    auto it = validhashes_.find( oldest.first );
    if( it != validhashes_.end() && it->second == oldest.second ) validhashes_.erase( it );
    validhashes_fifo_.pop_front();
  }
}

struct GeyserSubscribeReactor : public ::grpc::ServerBidiReactor<::geyser::SubscribeRequest, ::geyser::SubscribeUpdate> {
  struct UpdateSlot {
    ::google::protobuf::Arena arena;
    ::geyser::SubscribeUpdate * update = NULL;
    ulong bytes = 0UL;
    UpdateSlot * next = NULL;
  };

  static constexpr ulong kMaxQueuedBytes = 100UL << 20;

  GeyserSubscribeReactor(GeyserServiceImpl * serv, geys_filter_t * filter) : serv_(serv), filter_(filter) {
    StartRead(&request_);
  }

  ~GeyserSubscribeReactor() override {
    cleanup_slots_();
  }

  void OnReadDone(bool ok) override {
    if( request_.has_ping() ) {
      Update([this](::geyser::SubscribeUpdate * update) {
        auto * pong = update->mutable_pong();
        pong->set_id(request_.ping().id());
      });
    }

    if( ok ) {
      geys_filter_add_sub(filter_, &request_, this);
      StartRead(&request_);
    } else {
      Finish(::grpc::Status::OK);
    }
  }

  template <typename Fn>
  void Update( Fn fn ) {
    UpdateSlot * slot = acquire_slot_();
    auto * update = getSubscribeUpdate( &slot->arena );
    fn( update );
    slot->update = update;
    slot->bytes = (ulong)slot->arena.SpaceUsed();

    ::geyser::SubscribeUpdate * start = NULL;
    ulong queued_bytes_snapshot = 0UL;
    ulong slot_bytes = slot->bytes;
    bool overflow = false;
    {
      std::scoped_lock smut(mut_);
      if( FD_UNLIKELY( shutting_down_ ) ) {
        release_slot_(slot);
        return;
      }
      overflow = (queued_bytes_ + slot->bytes > kMaxQueuedBytes);
      if( overflow ) {
        queued_bytes_snapshot = queued_bytes_;
        release_slot_(slot);
      } else {
        if( queue_tail_ ) queue_tail_->next = slot;
        else queue_head_ = slot;
        queue_tail_ = slot;
        queued_bytes_ += slot->bytes;
        if( queue_head_ == slot ) start = slot->update;
      }
    }

    if( FD_UNLIKELY( overflow ) ) {
      FD_LOG_ERR(( "fd-yellowstone subscriber queue overflow (%lu queued, %lu new)", queued_bytes_snapshot, slot_bytes ));
    }

    if( start ) StartWrite( start );
  }

  void OnWriteDone(bool ok) override {
    ::geyser::SubscribeUpdate * start = NULL;
    {
      std::scoped_lock smut(mut_);
      if( FD_UNLIKELY( !queue_head_ ) ) return;
      UpdateSlot * done = queue_head_;
      queue_head_ = done->next;
      if( !queue_head_ ) queue_tail_ = NULL;
      queued_bytes_ -= done->bytes;
      if( FD_UNLIKELY( !ok ) ) shutting_down_ = true;
      release_slot_( done );
      if( ok && queue_head_ ) start = queue_head_->update;
    }
    if( start ) StartWrite( start );
  }

  void OnDone() override {
    geys_filter_un_sub(filter_, this);
    delete this;
  }

  UpdateSlot * acquire_slot_( void ) {
    UpdateSlot * slot = NULL;
    {
      std::scoped_lock smut(mut_);
      slot = free_list_;
      if( slot ) free_list_ = slot->next;
    }
    if( FD_UNLIKELY( !slot ) ) slot = new UpdateSlot();
    slot->arena.Reset();
    slot->update = NULL;
    slot->bytes = 0UL;
    slot->next = NULL;
    return slot;
  }

  void release_slot_( UpdateSlot * slot ) {
    slot->update = NULL;
    slot->bytes = 0UL;
    slot->next = free_list_;
    free_list_ = slot;
  }

  void cleanup_slots_( void ) {
    UpdateSlot * queue = NULL;
    UpdateSlot * free_list = NULL;
    {
      std::scoped_lock smut(mut_);
      shutting_down_ = true;
      queue = queue_head_;
      queue_head_ = NULL;
      queue_tail_ = NULL;
      queued_bytes_ = 0UL;
      free_list = free_list_;
      free_list_ = NULL;
    }

    while( queue ) {
      UpdateSlot * next = queue->next;
      delete queue;
      queue = next;
    }

    while( free_list ) {
      UpdateSlot * next = free_list->next;
      delete free_list;
      free_list = next;
    }
  }

  std::mutex mut_;
  GeyserServiceImpl * serv_ = NULL;
  geys_filter_t * filter_ = NULL;
  ::geyser::SubscribeRequest request_;
  UpdateSlot * queue_head_ = NULL;
  UpdateSlot * queue_tail_ = NULL;
  UpdateSlot * free_list_ = NULL;
  ulong queued_bytes_ = 0UL;
  bool shutting_down_ = false;
};

::grpc::ServerBidiReactor<::geyser::SubscribeRequest, ::geyser::SubscribeUpdate>*
GeyserServiceImpl::Subscribe(::grpc::CallbackServerContext* context) {
  return new GeyserSubscribeReactor(this, filt_);
}

::grpc::ServerUnaryReactor*
GeyserServiceImpl::SubscribeReplayInfo(::grpc::CallbackServerContext* context, const ::geyser::SubscribeReplayInfoRequest* request, ::geyser::SubscribeReplayInfoResponse* response) {
  class Reactor : public grpc::ServerUnaryReactor {
    public:
      Reactor(GeyserServiceImpl * serv, const ::geyser::SubscribeReplayInfoRequest* request, ::geyser::SubscribeReplayInfoResponse* response) {
        Finish(grpc::Status::OK);
      }
      void OnDone() override {
        delete this;
      }
  };
  return new Reactor(this, request, response);
}

::grpc::ServerUnaryReactor*
GeyserServiceImpl::Ping(::grpc::CallbackServerContext* context, const ::geyser::PingRequest* request, ::geyser::PongResponse* response) {
  class Reactor : public grpc::ServerUnaryReactor {
    public:
      Reactor(GeyserServiceImpl * serv, const ::geyser::PingRequest* request, ::geyser::PongResponse* response) {
        response->set_count( request->count() );
        Finish(grpc::Status::OK);
      }
      void OnDone() override {
        delete this;
      }
  };
  return new Reactor(this, request, response);
}

::grpc::ServerUnaryReactor*
GeyserServiceImpl::GetLatestBlockhash(::grpc::CallbackServerContext* context, const ::geyser::GetLatestBlockhashRequest* request, ::geyser::GetLatestBlockhashResponse* response) {
  class Reactor : public grpc::ServerUnaryReactor {
    public:
      Reactor(GeyserServiceImpl * serv, const ::geyser::GetLatestBlockhashRequest* request, ::geyser::GetLatestBlockhashResponse* response) {
        fd_replay_slot_completed_t lastinfo;
        {
          std::lock_guard<std::mutex> lk( serv->state_mu_ );
          lastinfo = serv->lastinfo_;
        }
        response->set_slot( lastinfo.slot );
        FD_BASE58_ENCODE_32_BYTES( lastinfo.block_hash.uc, hash_str );
        response->set_blockhash( hash_str, hash_str_len );
        response->set_last_valid_block_height( lastinfo.block_height );
        Finish(grpc::Status::OK);
      }
      void OnDone() override {
        delete this;
      }
  };
  return new Reactor(this, request, response);
}

::grpc::ServerUnaryReactor*
GeyserServiceImpl::GetBlockHeight(::grpc::CallbackServerContext* context, const ::geyser::GetBlockHeightRequest* request, ::geyser::GetBlockHeightResponse* response) {
  class Reactor : public grpc::ServerUnaryReactor {
    public:
      Reactor(GeyserServiceImpl * serv, const ::geyser::GetBlockHeightRequest* request, ::geyser::GetBlockHeightResponse* response) {
        ulong bh;
        {
          std::lock_guard<std::mutex> lk( serv->state_mu_ );
          bh = serv->lastinfo_.block_height;
        }
        response->set_block_height( bh );
        Finish(grpc::Status::OK);
      }
      void OnDone() override {
        delete this;
      }
  };
  return new Reactor(this, request, response);
}

::grpc::ServerUnaryReactor*
GeyserServiceImpl::GetSlot(::grpc::CallbackServerContext* context, const ::geyser::GetSlotRequest* request, ::geyser::GetSlotResponse* response) {
  class Reactor : public grpc::ServerUnaryReactor {
    public:
      Reactor(GeyserServiceImpl * serv, const ::geyser::GetSlotRequest* request, ::geyser::GetSlotResponse* response) {
        ulong slot;
        {
          std::lock_guard<std::mutex> lk( serv->state_mu_ );
          slot = serv->lastinfo_.slot;
        }
        response->set_slot( slot );
        Finish(grpc::Status::OK);
      }
      void OnDone() override {
        delete this;
      }
  };
  return new Reactor(this, request, response);
}

::grpc::ServerUnaryReactor*
GeyserServiceImpl::IsBlockhashValid(::grpc::CallbackServerContext* context, const ::geyser::IsBlockhashValidRequest* request, ::geyser::IsBlockhashValidResponse* response) {
  class Reactor : public grpc::ServerUnaryReactor {
    public:
      Reactor(GeyserServiceImpl * serv, const ::geyser::IsBlockhashValidRequest* request, ::geyser::IsBlockhashValidResponse* response) {
        fd_hash_t hash;
        if( fd_base58_decode_32( request->blockhash().c_str(), hash.uc ) == NULL ) {
          Finish(grpc::Status(::grpc::StatusCode::INVALID_ARGUMENT, "failed to decode hash"));
          return;
        }
        {
          std::lock_guard<std::mutex> lk( serv->state_mu_ );
          auto i = serv->validhashes_.find(hash);
          if( i == serv->validhashes_.end() )
            response->set_valid(false);
          else {
            response->set_slot(i->second);
            response->set_valid(true);
          }
        }
        Finish(grpc::Status::OK);
      }
      void OnDone() override {
        delete this;
      }
  };
  return new Reactor(this, request, response);
}

::grpc::ServerUnaryReactor*
GeyserServiceImpl::GetVersion(::grpc::CallbackServerContext* context, const ::geyser::GetVersionRequest* request, ::geyser::GetVersionResponse* response) {
  class Reactor : public grpc::ServerUnaryReactor {
    public:
      Reactor(GeyserServiceImpl * serv, const ::geyser::GetVersionRequest* request, ::geyser::GetVersionResponse* response) {
        response->set_version(FIREDANCER_VERSION);
        Finish(grpc::Status::OK);
      }
      void OnDone() override {
        delete this;
      }
  };
  return new Reactor(this, request, response);
}

static void
fillAcctInfo( ::geyser::SubscribeUpdateAccountInfo * info,
              fd_pubkey_t * key,
              fd_ed25519_sig_t const * sig,
              fd_account_meta_t * meta,
              const uchar * val,
              ulong val_sz ) {
  info->set_pubkey( (const char *)key->uc, 32U );
  info->set_lamports( meta->lamports );
  info->set_owner( (const char *)meta->owner, 32U );
  info->set_executable( meta->executable );
  info->set_data( (const char *)val, val_sz );
  info->set_txn_signature( (const char *)sig, 64 );
}

void
GeyserServiceImpl::updateAcct(GeyserSubscribeReactor_t * reactor, ulong slot, fd_pubkey_t * key, fd_ed25519_sig_t const * sig, fd_account_meta_t * meta, const uchar * val, ulong val_sz) {
  reactor->Update([&](::geyser::SubscribeUpdate * update) {
    auto * acct = update->mutable_account();
    acct->set_slot(slot);
    acct->set_is_startup(false);
    auto * info = acct->mutable_account();
    fillAcctInfo( info, key, sig, meta, val, val_sz );
  });
}

void
GeyserServiceImpl::updateSlot(GeyserSubscribeReactor_t * reactor, fd_replay_slot_completed_t * msg) {
  reactor->Update([&](::geyser::SubscribeUpdate * update) {
    auto * slot = update->mutable_slot();
    slot->set_slot(msg->slot);
    slot->set_parent(msg->parent_slot);
    slot->set_status(::geyser::SlotStatus::SLOT_COMPLETED);
  });
}

static void
addTxnAddressTableLookups(::solana::storage::ConfirmedBlock::Message * mess,
                          fd_txn_t const *                         txn,
                          uchar const *                            payload) {
  if( FD_LIKELY( txn->addr_table_lookup_cnt==0 ) ) return;

  fd_txn_acct_addr_lut_t const * luts = fd_txn_get_address_tables_const( txn );
  for( ulong i = 0UL; i < txn->addr_table_lookup_cnt; i++ ) {
    fd_txn_acct_addr_lut_t const * lut = &luts[i];
    fd_pubkey_t addr = FD_LOAD( fd_pubkey_t, payload + lut->addr_off );
    auto * lookup = mess->add_address_table_lookups();
    lookup->set_account_key( (const char *)&addr, 32 );
    lookup->set_writable_indexes( (const char *)(payload + lut->writable_off), lut->writable_cnt );
    lookup->set_readonly_indexes( (const char *)(payload + lut->readonly_off), lut->readonly_cnt );
  }
}

static void
fillTxnInfo( ::geyser::SubscribeUpdateTransactionInfo * info,
             fd_txn_t * txn,
             fd_pubkey_t * accs,
             fd_ed25519_sig_t const * sigs,
             uchar const * payload ) {
  info->set_signature( (const char *)sigs, 64 );
  auto * txn3 = info->mutable_transaction();
  txn3->mutable_signatures()->Reserve( (int)txn->signature_cnt );
  for( uint i = 0UL; i < txn->signature_cnt; i++ ) {
    auto * sig = txn3->add_signatures();
    sig->assign( (const char *)&sigs[i], 64 );
  }
  auto * mess = txn3->mutable_message();
  auto * head = mess->mutable_header();
  head->set_num_required_signatures( txn->signature_cnt );
  head->set_num_readonly_signed_accounts( txn->readonly_signed_cnt );
  head->set_num_readonly_unsigned_accounts( txn->readonly_unsigned_cnt );
  mess->mutable_account_keys()->Reserve( (int)txn->acct_addr_cnt );
  for( uint i = 0; i < txn->acct_addr_cnt; i++ ) {
    auto * key = mess->add_account_keys();
    key->assign( (const char *)&accs[i], 32 );
  }
  mess->set_versioned( txn->transaction_version!=FD_TXN_VLEGACY );
  mess->set_recent_blockhash( (const char *)fd_txn_get_recent_blockhash( txn, payload ), 32 );
  addTxnAddressTableLookups( mess, txn, payload );
}

void
GeyserServiceImpl::updateTxn(GeyserSubscribeReactor_t * reactor, fd_replay_slot_completed_t * msg, fd_txn_t * txn, fd_pubkey_t * accs, fd_ed25519_sig_t const * sigs, uchar const * payload) {
  reactor->Update([&](::geyser::SubscribeUpdate * update) {
    auto * txn2 = update->mutable_transaction();
    txn2->set_slot(msg->slot);
    auto * info = txn2->mutable_transaction();
    fillTxnInfo( info, txn, accs, sigs, payload );
  });
}

void
GeyserServiceImpl::updateTxnExec(GeyserSubscribeReactor_t * reactor, ulong slot, fd_txn_t * txn, fd_pubkey_t * accs, fd_ed25519_sig_t const * sigs, uchar const * payload) {
  reactor->Update([&](::geyser::SubscribeUpdate * update) {
    auto * txn2 = update->mutable_transaction();
    txn2->set_slot(slot);
    auto * info = txn2->mutable_transaction();
    fillTxnInfo( info, txn, accs, sigs, payload );
  });
}

void
GeyserServiceImpl::addAcct(::geyser::SubscribeUpdateBlock * blk, ulong slot, fd_pubkey_t * key, fd_ed25519_sig_t const * sig, fd_account_meta_t * meta, const uchar * val, ulong val_sz) {
  auto * info = blk->add_accounts();
  fillAcctInfo( info, key, sig, meta, val, val_sz );
  blk->set_updated_account_count(blk->updated_account_count() + 1);
}

void
GeyserServiceImpl::addTxn(::geyser::SubscribeUpdateBlock * blk, fd_replay_slot_completed_t * msg, fd_txn_t * txn, fd_pubkey_t * accs, fd_ed25519_sig_t const * sigs, uchar const * payload) {
  (void)msg;
  auto * info = blk->add_transactions();
  fillTxnInfo( info, txn, accs, sigs, payload );
  blk->set_executed_transaction_count(blk->executed_transaction_count() + 1);
}

void
GeyserServiceImpl::sendUpdateBlock( GeyserSubscribeReactor_t * reactor, ::geyser::SubscribeUpdateBlock * blk, fd_replay_slot_completed_t * msg ) {
  if( !blk ) return;
  blk->set_slot(msg->slot);
  FD_BASE58_ENCODE_32_BYTES( msg->block_hash.uc, hash_str );
  blk->set_blockhash( hash_str, hash_str_len );
  auto * bh = blk->mutable_block_height();
  bh->set_block_height(msg->block_height);
  blk->set_parent_slot(msg->parent_slot);

  reactor->Update([&](::geyser::SubscribeUpdate * update) {
    update->mutable_block()->CopyFrom(*blk);
  });
  delete blk;
}
