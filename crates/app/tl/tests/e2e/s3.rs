//! A bucket of S3 in memory, over real HTTP, as far as small stores need it. It lets in one access key.
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

const DATE: &str = "Fri, 13 Feb 2009 23:31:30 GMT";

#[derive(Default)]
struct Objects {
    /// The contents and the version of each key.
    kept: BTreeMap<String, (Vec<u8>, u64)>,
    clock: u64,
    /// Requests with another access key.
    strangers: usize,
}

pub struct S3 {
    pub endpoint: String,
    objects: Arc<Mutex<Objects>>,
    stopped: Arc<AtomicBool>,
    listener: Option<JoinHandle<()>>,
}

impl Drop for S3 {
    fn drop(&mut self) {
        self.stopped.store(true, SeqCst);
        // One more connection, so that the listener looks. Without it there would be nothing to wait for.
        if TcpStream::connect(self.endpoint.trim_start_matches("http://")).is_ok() {
            self.listener.take().map(JoinHandle::join);
        }
    }
}

struct Request {
    method: String,
    key: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

type Reply = (u16, Vec<(&'static str, String)>, Vec<u8>);

impl S3 {
    /// Serve the bucket `data` to the holder of the access key `id`.
    pub fn start(id: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let objects = Arc::<Mutex<Objects>>::default();
        let (shared, stopped) = (objects.clone(), Arc::<AtomicBool>::default());
        let stop = stopped.clone();
        let listener = std::thread::spawn(move || {
            for stream in listener.incoming().take_while(|_| !stop.load(SeqCst)) {
                let objects = shared.clone();
                // A client that goes away ends its connection with an error.
                std::thread::spawn(move || {
                    let _gone = serve(&stream.unwrap(), id, &objects);
                });
            }
        });
        Self { endpoint, objects, stopped, listener: Some(listener) }
    }

    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().kept.keys().cloned().collect()
    }

    /// Lose everything, as if somebody had emptied the bucket.
    pub fn wipe(&self) {
        self.objects.lock().unwrap().kept.clear();
    }

    pub fn put(&self, key: &str, data: &[u8]) {
        let mut objects = self.objects.lock().unwrap();
        objects.clock += 1;
        let version = objects.clock;
        objects.kept.insert(key.into(), (data.into(), version));
    }

    pub fn remove(&self, key: &str) {
        assert!(self.objects.lock().unwrap().kept.remove(key).is_some(), "{key}");
    }

    /// The contents of `store.toml`.
    pub fn header(&self) -> Vec<u8> {
        self.get("store.toml")
    }

    pub fn get(&self, key: &str) -> Vec<u8> {
        self.objects.lock().unwrap().kept[key].0.clone()
    }

    pub fn strangers(&self) -> usize {
        self.objects.lock().unwrap().strangers
    }
}

fn serve(stream: &TcpStream, id: &str, objects: &Mutex<Objects>) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    while let Some(request) = read(&mut reader)? {
        let known = request.headers.get("authorization");
        let (status, headers, body) =
            match known.is_some_and(|sent| sent.contains(&format!("Credential={id}/"))) {
                true => objects.lock().unwrap().answer(&request),
                false => {
                    objects.lock().unwrap().strangers += 1;
                    (403, Vec::new(), error("InvalidAccessKeyId"))
                }
            };
        let mut head = format!("HTTP/1.1 {status} S\r\ndate: {DATE}\r\n");
        if !headers.iter().any(|(name, _)| *name == "content-length") {
            head += &format!("content-length: {}\r\n", body.len());
        }
        for (name, value) in headers {
            head += &format!("{name}: {value}\r\n");
        }
        let mut stream = stream;
        stream.write_all(format!("{head}\r\n").as_bytes())?;
        stream.write_all(&body)?;
    }
    Ok(())
}

/// The next request of a connection, or `None` at its end.
fn read(reader: &mut impl BufRead) -> std::io::Result<Option<Request>> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Ok(None);
    }
    let mut parts = line.split(' ');
    let (method, target) = (parts.next().unwrap().to_owned(), parts.next().unwrap().to_owned());
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let Some((name, value)) = line.trim_end().split_once(':') else { break };
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let mut body = vec![0; headers.get("content-length").map_or(0, |len| len.parse().unwrap())];
    reader.read_exact(&mut body)?;
    let url = url::Url::parse(&format!("http://s3{target}")).unwrap();
    // A plus sign in a path is no space.
    let path = url.path().replace('+', "%2B");
    let path = url::form_urlencoded::parse(path.as_bytes()).next().unwrap().0.into_owned();
    let key = path.strip_prefix("/data").unwrap().trim_start_matches('/').to_owned();
    Ok(Some(Request { method, key, query: url.query_pairs().into_owned().collect(), headers, body }))
}

fn error(code: &str) -> Vec<u8> {
    format!("<Error><Code>{code}</Code><Message>m</Message></Error>").into()
}

impl Objects {
    fn answer(&mut self, request: &Request) -> Reply {
        let Request { method, key, query, headers, body } = request;
        let found = self.kept.get(key);
        let tag = |version: u64| ("etag", format!("\"{version}\""));
        let same =
            headers.get("if-match").is_none_or(|sent| found.is_some_and(|(_, at)| *sent == tag(*at).1));
        if !same || headers.contains_key("if-none-match") && found.is_some() {
            return (412, Vec::new(), error("PreconditionFailed"));
        }
        match (method.as_str(), key.as_str()) {
            ("GET", "") => (200, Vec::new(), self.list(query)),
            ("POST", "") if query.contains_key("delete") => {
                let text = std::str::from_utf8(body).unwrap();
                for key in text.split("<Key>").skip(1).map(|rest| rest.split("</Key>").next().unwrap()) {
                    self.kept.remove(key);
                }
                (200, Vec::new(), b"<DeleteResult></DeleteResult>".to_vec())
            }
            ("PUT", _) if query.is_empty() => {
                self.clock += 1;
                self.kept.insert(key.clone(), (body.clone(), self.clock));
                (200, vec![tag(self.clock)], Vec::new())
            }
            ("GET" | "HEAD", _) => {
                let Some((data, version)) = found else { return (404, Vec::new(), error("NoSuchKey")) };
                let mut said = vec![tag(*version)];
                if method == "HEAD" {
                    said.push(("content-length", data.len().to_string()));
                    return (200, said, Vec::new());
                }
                let Some(range) = headers.get("range") else { return (200, said, data.clone()) };
                let (start, last) = range.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
                let (start, last): (usize, usize) = (start.parse().unwrap(), last.parse().unwrap());
                let last = last.min(data.len().saturating_sub(1));
                said.push(("content-range", format!("bytes {start}-{last}/{}", data.len())));
                (206, said, data.get(start..=last).unwrap_or_default().to_vec())
            }
            other => panic!("unexpected request {other:?}"),
        }
    }

    fn list(&self, query: &BTreeMap<String, String>) -> Vec<u8> {
        let asked = |name: &str| query.get(name).map_or("", String::as_str);
        let after = asked("start-after").max(asked("continuation-token"));
        let limit: usize = asked("max-keys").parse().unwrap();
        let fits = |key: &&String| key.starts_with(asked("prefix")) && key.as_str() > after;
        let all: Vec<_> = self.kept.keys().filter(fits).collect();
        let page = &all[..all.len().min(limit)];
        let more = page.len() < all.len();
        let item = |key: &&String| {
            let len = self.kept[*key].0.len();
            format!(
                "<Contents><Key>{key}</Key><LastModified>2009-02-13T23:31:30.123Z</LastModified><ETag>x</ETag>\
                 <Size>{len}</Size></Contents>"
            )
        };
        let items: String = page.iter().map(item).collect();
        let next = page.last().filter(|_| more);
        let next = next
            .map_or_else(String::new, |key| format!("<NextContinuationToken>{key}</NextContinuationToken>"));
        format!("<ListBucketResult><IsTruncated>{more}</IsTruncated>{next}{items}</ListBucketResult>").into()
    }
}
