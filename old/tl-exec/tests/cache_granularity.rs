use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use futures_core::Stream;
use futures_util::future::BoxFuture;
use std::{
    pin::pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use tl_core::{Error, Map, Result, Set};
use tl_exec::{
    CheckedOutput, Emission, Invocation, Output, Read, Streams, Task, ValueEntry, ValueIndex, ValueKey,
    WorkerCall, execute,
};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputOrder, InputRef, InvocationScope, LineageId, OpKind,
    OpNode, OutputDelivery, PersistMode, Projection, Runtime, TypeSpec,
};
use tl_work::{
    BucketKey, CheckpointRef, ChunkVersion, Destination, PortReceipt, StageWork, UnitKey, ValueMode,
    ValuePolicy, WorkKind, WorkVolume,
};

#[path = "cache_granularity/values.rs"]
mod values;

fn ready<T>(f: impl Future<Output = T>) -> T {
    match pin!(f).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(v) => v,
        Poll::Pending => panic!("unexpected pending future"),
    }
}
