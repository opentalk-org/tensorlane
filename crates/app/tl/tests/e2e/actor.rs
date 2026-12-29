//! `tl __actor`, with a client that speaks the protocol of its socket.
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::process::Child;
use std::time::Duration;

use serde_json::{Value, json};

use crate::desk::{Desk, python};

const LIFETIME: &str = "0123456789abcdef0123456789abcdef";
const CODE: &str = "class Sum:\n    def __init__(self, start: int):\n        self.total = start\n\
    \x20   def add(self, x: int) -> int:\n        self.total += x\n        return self.total\n\
    \x20   def fail(self):\n        raise ValueError('unlucky')\n\
    \x20   def upto(self, n: int = 2, *, step=1):\n        yield from range(0, n, step)\n\
    \x20   def running(self, values, plus: int = 0):\n        for value in values:\n            self.total += value\n\
    \x20           yield self.total + plus\n\
    \x20   def first(self, values) -> int:\n        return next(values)\n";

struct Actor {
    child: Child,
    socket: UnixStream,
    position: u64,
}

impl Actor {
    /// Start the command. The answer is its first line, or what it complains about.
    fn start(desk: &Desk, how: &str) -> Result<(Child, Value), String> {
        let mut child =
            desk.command("__actor acc --json").stdin(std::process::Stdio::piped()).spawn().unwrap();
        child.stdin.as_mut().unwrap().write_all(format!("{how}{LIFETIME}").as_bytes()).unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.as_mut().unwrap()).read_line(&mut line).unwrap();
        match serde_json::from_str::<Value>(&line).ok().filter(|said| said["ticket"].is_string()) {
            Some(peer) => Ok((child, peer)),
            None => {
                let done = child.wait_with_output().unwrap();
                assert!(!done.status.success());
                Err(line + &String::from_utf8(done.stderr).unwrap())
            }
        }
    }

    fn open(desk: &Desk, how: &str) -> Self {
        let (child, peer) = Self::start(desk, how).unwrap();
        let address = peer["address"].as_str().unwrap();
        assert_eq!(crate::desk::mode(address.as_ref()), 0o600);
        let mut socket = UnixStream::connect(address).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        socket.write_all(peer["ticket"].as_str().unwrap().as_bytes()).unwrap();
        let mut position = [0; 8];
        socket.read_exact(&mut position).unwrap();
        let mut actor = Self { child, socket, position: u64::from_be_bytes(position) };
        let methods = json!({
            "add": {"params": [["x", 1, false]]},
            "fail": {"params": []},
            "upto": {"params": [["n", 1, true], ["step", 3, true]]},
            "running": {"params": [["values", 1, false], ["plus", 1, true]]},
            "first": {"params": [["values", 1, false]]},
        });
        assert_eq!(actor.receive(), ('M', methods));
        actor.socket.write_all(b"S").unwrap();
        actor
    }

    fn send(&mut self, call: &str) {
        self.frame(b'C', call);
    }

    fn frame(&mut self, tag: u8, body: &str) {
        self.socket.write_all(&[tag]).unwrap();
        self.socket.write_all(&u32::try_from(body.len()).unwrap().to_be_bytes()).unwrap();
        self.socket.write_all(body.as_bytes()).unwrap();
    }

    fn receive(&mut self) -> (char, Value) {
        let mut head = [0; 5];
        if let Err(error) = self.socket.read_exact(&mut head) {
            let mut said = String::new();
            self.child.stderr.as_mut().unwrap().read_to_string(&mut said).unwrap();
            panic!("{error}: {said}");
        }
        let size = u32::from_be_bytes(head[1..].try_into().unwrap());
        let mut body = vec![0; size as usize];
        self.socket.read_exact(&mut body).unwrap();
        (head[0].into(), serde_json::from_slice(&body).unwrap())
    }

    /// Hang up, and return whether the command ends well.
    fn close(mut self) -> bool {
        // Its standard input is another way to end it. `wait` would close that at the same moment.
        let _input = self.child.stdin.take();
        drop(self.socket);
        self.child.wait().unwrap().success()
    }
}

fn desk() -> Option<Desk> {
    python()?;
    let desk = Desk::new();
    desk.write("a.py", CODE);
    desk.write("a.tlane", "from \"a.py\" import Sum\nactor acc = Sum(start = 10)\n");
    desk.tl("check --codegen --update-lock").ok();
    Some(desk)
}

#[test]
fn an_actor_answers_and_goes_on_where_it_was() {
    let Some(desk) = desk() else { return };
    let mut actor = Actor::open(&desk, "N");
    assert_eq!(actor.position, 0);
    actor.send("[0,\"add\",[7],{}]");
    assert_eq!(actor.receive(), ('V', json!([0, 17])));
    actor.send("[1,\"fail\",[],{}]");
    let (tag, raised) = actor.receive();
    assert_eq!((tag, &raised[0], &raised[1]), ('E', &json!(1), &json!("ValueError")));
    assert!(raised[2].as_str().unwrap().contains("unlucky"), "{raised}");
    actor.send("[2,\"_total\",[],{}]");
    assert_eq!(actor.receive().0, 'E');
    actor.send("[3,\"upto\",[],{\"n\":2}]");
    assert_eq!(
        [actor.receive(), actor.receive(), actor.receive()],
        [('Y', json!([3, 0])), ('Y', json!([3, 1])), ('V', json!([3, null]))]
    );
    assert!(Actor::start(&desk, "R").unwrap_err().contains("somebody else holds"));
    assert!(actor.close());

    assert!(Actor::start(&desk, "N").unwrap_err().contains("exists already"));
    let mut actor = Actor::open(&desk, "R");
    let next = actor.position;
    assert_eq!(next, 2, "calls that failed changed nothing");
    actor.send(&format!("[{next},\"add\",[1],{{}}]"));
    assert_eq!(actor.receive(), ('V', json!([next, 18])));
    assert!(actor.close());

    desk.write("a.py", &CODE.replace("+= x", "+= 2 * x"));
    assert!(Actor::start(&desk, "R").unwrap_err().contains("the actor changed"));
}

#[test]
fn a_method_answers_while_its_values_still_come() {
    let Some(desk) = desk() else { return };
    let mut actor = Actor::open(&desk, "N");
    actor.frame(b'N', "[0,\"running\",[],{\"plus\":100},\"values\"]");
    // Each answer is out before the next value is sent.
    for (value, total) in [(1, 111), (2, 113)] {
        actor.frame(b'I', &format!("[{value}]"));
        assert_eq!(actor.receive(), ('Y', json!([0, total])));
    }
    actor.frame(b'Z', "0");
    assert_eq!(actor.receive(), ('V', json!([0, null])));

    // A method that wants no more says so, and the client goes on with its next call.
    actor.frame(b'N', "[1,\"first\",[],{},\"values\"]");
    actor.frame(b'I', "[7]");
    assert_eq!(actor.receive().0, 'Q');
    actor.frame(b'I', "[8]");
    actor.frame(b'Z', "0");
    assert_eq!(actor.receive(), ('V', json!([1, 7])));
    actor.send("[2,\"add\",[1],{}]");
    assert_eq!(actor.receive(), ('V', json!([2, 14])));

    // A client that leaves in the middle changes nothing.
    actor.frame(b'N', "[3,\"running\",[],{},\"values\"]");
    actor.frame(b'I', "[1000]");
    assert_eq!(actor.receive(), ('Y', json!([3, 1014])));
    assert!(!actor.close());
    let mut actor = Actor::open(&desk, "R");
    actor.send("[3,\"add\",[1],{}]");
    assert_eq!(actor.receive(), ('V', json!([3, 15])));
}

#[test]
fn a_wrong_ticket_or_call_ends_the_actor() {
    let Some(desk) = desk() else { return };
    let (mut child, peer) = Actor::start(&desk, "N").unwrap();
    let mut socket = UnixStream::connect(peer["address"].as_str().unwrap()).unwrap();
    socket.write_all(&[b'x'; 32]).unwrap();
    assert_eq!(socket.read(&mut [0]).unwrap(), 0, "it says nothing");
    assert!(!child.wait().unwrap().success());

    for lossy in ["NaN", "[1e309]", "{\"a\":1,\"a\":2}"] {
        let mut actor = Actor::open(&desk, "N");
        actor.send(&format!("[0,\"add\",[{lossy}],{{}}]"));
        assert_eq!(actor.socket.read(&mut [0]).unwrap(), 0, "{lossy}");
        assert!(!actor.close(), "{lossy}");
    }
    assert!(Actor::start(&desk, "R").unwrap_err().contains("no state"));
}
