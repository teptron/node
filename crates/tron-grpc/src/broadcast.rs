//! `BroadcastTransaction` and `GetShieldTransactionHash` with the bytes of their
//! message.
//!
//! The generated server decodes a request before a method sees it, and decoding
//! loses the fields it does not know. Inside `raw_data` those are signed: without
//! them the transaction has another id and its signature is somebody else's. So
//! these methods are answered here, from the bytes as they came; every other
//! goes to the generated server.

use std::convert::Infallible;
use std::marker::PhantomData;
use std::task::{Context, Poll};

use prost::bytes::{Buf, Bytes};
use prost::Message;
use tonic::body::BoxBody;
use tonic::codec::{Codec, DecodeBuf, Decoder, ProstCodec};
use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
use tonic::server::{NamedService, UnaryService};
use tonic::{Request, Response, Status};
use tron_proto::protocol::{BytesMessage, Return, Transaction};

use crate::proto::wallet_server::WalletServer;
use crate::service::WalletService;

const BROADCAST_TRANSACTION: &str = "/protocol.Wallet/BroadcastTransaction";
const SHIELD_TRANSACTION_HASH: &str = "/protocol.Wallet/GetShieldTransactionHash";

/// The `Wallet` service of a node.
#[derive(Clone)]
pub(crate) struct WalletOverBytes {
    wallet: WalletService,
    generated: WalletServer<WalletService>,
    max_decoding_bytes: usize,
}

impl WalletOverBytes {
    pub(crate) fn new(wallet: WalletService, max_decoding_bytes: usize) -> Self {
        let generated = WalletServer::new(wallet.clone()).max_decoding_message_size(max_decoding_bytes);
        Self { wallet, generated, max_decoding_bytes }
    }
}

impl NamedService for WalletOverBytes {
    const NAME: &'static str = <WalletServer<WalletService> as NamedService>::NAME;
}

impl<B> Service<http::Request<B>> for WalletOverBytes
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<BoxBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let (wallet, limit) = (self.wallet.clone(), self.max_decoding_bytes);
        match request.uri().path() {
            BROADCAST_TRANSACTION => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(TransactionBytes::<Return>(PhantomData));
                grpc = grpc.max_decoding_message_size(limit);
                Ok(grpc.unary(Broadcast(wallet), request).await)
            }),
            SHIELD_TRANSACTION_HASH => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(TransactionBytes::<BytesMessage>(PhantomData));
                grpc = grpc.max_decoding_message_size(limit);
                Ok(grpc.unary(ShieldHash, request).await)
            }),
            _ => self.generated.call(request),
        }
    }
}

struct Broadcast(WalletService);

impl UnaryService<Bytes> for Broadcast {
    type Response = Return;
    type Future = BoxFuture<Response<Return>, Status>;

    fn call(&mut self, request: Request<Bytes>) -> Self::Future {
        let wallet = self.0.clone();
        Box::pin(async move { Ok(Response::new(wallet.broadcast(request.get_ref()).await)) })
    }
}

struct ShieldHash;

impl UnaryService<Bytes> for ShieldHash {
    type Response = BytesMessage;
    type Future = BoxFuture<Response<BytesMessage>, Status>;

    fn call(&mut self, request: Request<Bytes>) -> Self::Future {
        let hash = crate::service::shield_transaction_hash(request.get_ref());
        Box::pin(async move { hash.map(Response::new) })
    }
}

/// The request as its bytes, once they are known to be a transaction; the answer
/// is an `R`.
struct TransactionBytes<R>(PhantomData<R>);

impl<R: Message + 'static> Codec for TransactionBytes<R> {
    type Encode = R;
    type Decode = Bytes;
    type Encoder = <ProstCodec<R, Transaction> as Codec>::Encoder;
    type Decoder = Self;

    fn encoder(&mut self) -> Self::Encoder {
        ProstCodec::<R, Transaction>::default().encoder()
    }

    fn decoder(&mut self) -> Self::Decoder {
        Self(PhantomData)
    }
}

impl<R: Message + 'static> Decoder for TransactionBytes<R> {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        let bytes = src.copy_to_bytes(src.remaining());
        tron_proto::decode_lenient::<Transaction>(&bytes).map_err(|e| Status::internal(e.to_string()))?;
        Ok(Some(bytes))
    }
}
