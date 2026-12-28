use std::future::Future;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex};

use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::resource::v1::Resource;
use oteltap_core::ResourceTelemetry;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio_stream::Stream;
use tokio_stream::wrappers::UnboundedReceiverStream;

pub(crate) type Predicate<I> = Box<dyn Fn(&I, Option<&Resource>, Option<&InstrumentationScope>) -> bool + Send>;

// Fans telemetry of one signal type, received from oteltap-core, out to streams and awaiters
pub(crate) struct ResourceTelemetryDispatcher<R: ResourceTelemetry> {
    subscribers: Mutex<Vec<UnboundedSender<R>>>,
    awaiters: Mutex<Vec<(Predicate<R::Item>, oneshot::Sender<R::Item>)>>,
}

impl<R: ResourceTelemetry> ResourceTelemetryDispatcher<R> {

    // Creates a ResourceTelemetryDispatcher and starts a thread forwarding everything that comes from the given channel to it.
    // The thread ends when the channel disconnects, i.e. when the OtelReceiver is dropped.
    pub(crate) fn start_forwarding(receiver: Receiver<R>, print_as_ndjson: bool) -> Arc<Self> {

        let dispatcher = Arc::new(Self { subscribers: Mutex::new(Vec::new()), awaiters: Mutex::new(Vec::new()) });
        let dispatcher_clone = dispatcher.clone();

        std::thread::spawn(move || {

            for item in receiver {

                if print_as_ndjson {
                    item.print_as_ndjson();
                }

                dispatcher_clone.push(item);
            }
        });

        dispatcher
    }

    // Subscribes immediately (not on first poll), so nothing received after this call is missed
    pub(crate) fn subscribe(&self) -> impl Stream<Item = R> + Send + Unpin + use<R> {

        let (tx, rx) = unbounded_channel();
        self.subscribers.lock().unwrap().push(tx);
        UnboundedReceiverStream::new(rx)
    }

    // Registers immediately (not on first poll). Resolves to None if the ResourceTelemetryDispatcher gets closed first.
    pub(crate) fn await_item(&self, predicate: Predicate<R::Item>) -> impl Future<Output = Option<R::Item>> + Send + use<R> {

        let (tx, rx) = oneshot::channel();
        self.awaiters.lock().unwrap().push((predicate, tx));
        async move { rx.await.ok() }
    }

    // Ends all streams and resolves all pending awaiters with None
    pub(crate) fn close(&self) {

        self.subscribers.lock().unwrap().clear();
        self.awaiters.lock().unwrap().clear();
    }

    fn push(&self, item: R) {

        // Streams that were dropped fail to receive, and get removed
        self.subscribers.lock().unwrap().retain(|subscriber| subscriber.send(item.clone()).is_ok());

        let mut awaiters = self.awaiters.lock().unwrap();

        // Removing awaiters whose futures were dropped (cancelled)
        awaiters.retain(|(_, tx)| !tx.is_closed());

        item.for_each_item(|item, resource, scope| {

            // Each item completes at most one awaiter, the earliest registered matching one.
            // Intentionally so - multiple awaiters must complete independently, and in order.
            while let Some(i) = awaiters.iter().position(|(predicate, _)| predicate(item, resource, scope)) {

                let (_, tx) = awaiters.remove(i);

                // Fails if that awaiter's future has just been dropped. Offering the item to the next one then.
                if tx.send(item.clone()).is_ok() {
                    break;
                }
            }
        });
    }
}
