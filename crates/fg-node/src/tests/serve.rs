use super::*;
use fg_model::wire::ActorCall;

#[tokio::test]
async fn actor_calls_reach_the_driver_until_the_gen_closes() {
    let actors = Arc::new(Actors::default());
    let (served, mut asks) = (actors.clone(), actors.open("counter", GenId(4), "t"));
    tokio::spawn(async move {
        while let Some((call, reply)) = asks.recv().await {
            drop(reply.send(Msg::Mark(Mark::Settled(call.seq))));
        }
    });
    let (client, node) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    tokio::spawn(async move {
        while let Some(s) = node.accept().await {
            if let Err(e) = actor(&served, &s).await {
                drop(s.send(Msg::Failed(e.failure())).await);
            }
        }
    });
    let body = || arrow_array::RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
    let ask = async |name: &str, seq| {
        let s = client.open(name).await.unwrap();
        s.send(Msg::ActorCall(ActorCall { seq, method: "add".into(), body: body() })).await.unwrap();
        s.recv().await.unwrap()
    };
    assert!(matches!(ask("actor/counter/1/t", 7).await, Some(Msg::Mark(Mark::Settled(7)))), "the reply");
    assert!(matches!(ask("actor/counter/2/forged", 8).await, Some(Msg::Failed(_))), "a wrong ticket");
    actors.close(GenId(4)); // the lease ended or was fenced
    assert!(matches!(ask("actor/counter/3/t", 9).await, Some(Msg::Failed(_))), "no actor here any more");
}
