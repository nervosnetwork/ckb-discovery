use async_trait::async_trait;
use ckb_discovery::handler::Handler;
use ckb_discovery_types::{CKBNetworkType, ReachableInfo};
use ckb_types::{bytes::Bytes, packed, prelude::*};
use p2p::{
    builder::{MetaBuilder, ServiceBuilder},
    context::{ProtocolContext, ProtocolContextMutRef},
    multiaddr::Multiaddr,
    secio::SecioKeyPair,
    service::{ProtocolHandle, TargetProtocol},
    traits::ServiceProtocol,
    ProtocolId,
};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::codec::length_delimited;

const DISCOVERY: usize = 1;

struct Responder(Bytes);

#[async_trait]
impl ServiceProtocol for Responder {
    async fn init(&mut self, _context: &mut ProtocolContext) {}

    async fn received(&mut self, context: ProtocolContextMutRef<'_>, _data: Bytes) {
        context.send_message(self.0.clone()).await.unwrap();
    }
}

fn nodes(addresses: Vec<Vec<u8>>) -> Bytes {
    let addresses: Vec<packed::Bytes> = addresses
        .into_iter()
        .map(|bytes| {
            packed::Bytes::new_builder()
                .set(bytes.into_iter().map(Into::into).collect())
                .build()
        })
        .collect();
    packed::DiscoveryMessage::new_builder()
        .payload(
            packed::DiscoveryPayload::new_builder()
                .set(
                    packed::Nodes::new_builder()
                        .announce(false.pack())
                        .items(
                            packed::NodeVec::new_builder()
                                .set(vec![packed::Node::new_builder()
                                    .addresses(addresses.pack())
                                    .build()])
                                .build(),
                        )
                        .build(),
                )
                .build(),
        )
        .build()
        .as_bytes()
}

async fn peer(reply: Bytes) -> (Multiaddr, tokio::task::JoinHandle<()>) {
    let meta = MetaBuilder::default()
        .id(ProtocolId::new(DISCOVERY))
        .support_versions(vec!["3".to_owned()])
        .name(|_| "/ckb/discovery".to_owned())
        .codec(|| Box::new(length_delimited::Builder::new().new_codec()))
        .service_handle(move || ProtocolHandle::Callback(Box::new(Responder(reply.clone()))))
        .build();
    let mut service = ServiceBuilder::new()
        .insert_protocol(meta)
        .forever(true)
        .handshake_type(SecioKeyPair::secp256k1_generated().into())
        .build(());
    let address = service
        .listen("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .await
        .unwrap();
    let task = tokio::spawn(async move { service.run().await });
    (address, task)
}

#[tokio::test]
async fn malformed_discovery_addresses_do_not_stop_service() {
    let mqtt = paho_mqtt::AsyncClient::new("tcp://127.0.0.1:1883").unwrap();
    let (reachable_tx, mut reachable_rx) = mpsc::channel::<ReachableInfo>(8);
    let handler = Handler::new(CKBNetworkType::Mirana, mqtt, reachable_tx);
    let meta = MetaBuilder::default()
        .id(ProtocolId::new(DISCOVERY))
        .support_versions(vec!["3".to_owned()])
        .name(|_| "/ckb/discovery".to_owned())
        .codec(|| Box::new(length_delimited::Builder::new().new_codec()))
        .service_handle(move || ProtocolHandle::Callback(Box::new(handler.clone())))
        .build();
    let mut service = ServiceBuilder::new()
        .insert_protocol(meta)
        .forever(true)
        .handshake_type(SecioKeyPair::secp256k1_generated().into())
        .build(());
    let control = service.control().clone();
    let service_task = tokio::spawn(async move { service.run().await });
    let valid: Multiaddr = "/ip4/198.51.100.10/tcp/8114".parse().unwrap();
    let next_valid: Multiaddr = "/ip4/198.51.100.11/tcp/8114".parse().unwrap();

    for (index, malformed) in [
        nodes(vec![vec![0xde, 0xad]]),
        nodes(vec![valid.to_vec(), vec![0xde, 0xad]]),
    ]
    .into_iter()
    .enumerate()
    {
        let (address, peer_task) = peer(malformed).await;
        control
            .dial(address, TargetProtocol::Single(ProtocolId::new(DISCOVERY)))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !service_task.is_finished(),
            "malformed discovery address stopped service"
        );
        if index == 0 {
            assert!(
                reachable_rx.try_recv().is_err(),
                "invalid primary address was published"
            );
        } else {
            let discovered = reachable_rx.try_recv().unwrap();
            assert_eq!(discovered.peer.addresses.len(), 1);
            assert_eq!(
                discovered.peer.addresses[0].address.to_string(),
                "198.51.100.10"
            );
        }
        peer_task.abort();
    }

    let (address, peer_task) = peer(nodes(vec![next_valid.to_vec()])).await;
    control
        .dial(address, TargetProtocol::Single(ProtocolId::new(DISCOVERY)))
        .await
        .unwrap();
    let discovered = tokio::time::timeout(Duration::from_secs(5), reachable_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        discovered.peer.addresses[0].address.to_string(),
        "198.51.100.11"
    );
    assert!(!service_task.is_finished());
    control.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), service_task)
        .await
        .unwrap()
        .unwrap();
    peer_task.abort();
}
