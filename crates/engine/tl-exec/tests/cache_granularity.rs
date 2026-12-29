use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use futures_util::future::BoxFuture;
use std::{
    pin::pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use tl_core::{Error, Map, Result};
use tl_exec::{
    AssignedUnit, CheckedOutput, Destination, Emission, Invocation, Output, PortReceipt, Read, Streams, Task,
    UnitRef, ValueEntry, ValueIndex, ValueKey, WorkerCall, execute,
};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputOrder, InputRef, InvocationScope, LineageId, OpKind,
    OpNode, OutputDelivery, PersistMode, Projection, Runtime, TypeSpec,
};
use tl_types::{StageWork, ValueMode, ValuePolicy, WorkKind, WorkVolume};

#[path = "cache_granularity/values.rs"]
mod values;

fn ready<T>(f: impl Future<Output = T>) -> T {
    match pin!(f).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(v) => v,
        Poll::Pending => panic!("unexpected pending future"),
    }
}
