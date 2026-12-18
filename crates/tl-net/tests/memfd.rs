#![cfg(target_os = "linux")]
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::process::Command;
use std::time::Duration;
use tl_net::{Credit, Payload, PeerStream, Sealed, unix};
use tokio::net::{UnixListener, UnixStream};
use tokio::time::timeout;

const WINDOW: Credit = Credit { frames: 2, bytes: 1 << 22 };

#[tokio::test]
async fn shared_file_survives_sender_close_across_processes() {
    const CHILD: &str = "TL_NET_TEST_SOCKET";
    if let Some(path) = std::env::var_os(CHILD) {
        let socket = UnixStream::connect(path).await.unwrap();
        let uid = socket.peer_cred().unwrap().uid();
        let b = unix(socket, uid, &[WINDOW]).unwrap().remove(0);
        let frame = b.receive().await.unwrap().unwrap();
        let Payload::Shared(sealed) = &*frame else { panic!() };
        let mut buf = [0; 4];
        sealed.file().read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"test");
        assert!(sealed.file().write_at(b"!", 0).is_err());
        let ino = sealed.file().metadata().unwrap().ino();
        b.send(Payload::Bytes(ino.to_be_bytes().to_vec().into())).await.unwrap();
        b.finish().unwrap();
        assert!(b.receive().await.unwrap().is_none());
        return;
    }
    let path = std::env::temp_dir().join(format!("tl-net-{}.sock", std::process::id()));
    let listener = UnixListener::bind(&path).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "shared_file_survives_sender_close_across_processes"])
        .env(CHILD, &path)
        .spawn()
        .unwrap();
    let result = timeout(Duration::from_secs(5), async {
        let (socket, _) = listener.accept().await.unwrap();
        let uid = socket.peer_cred().unwrap().uid();
        let a = unix(socket, uid, &[WINDOW]).unwrap().remove(0);
        let mut file =
            File::from(memfd_create("test", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap());
        file.write_all(b"test").unwrap();
        let ino = file.metadata().unwrap().ino();
        assert!(Sealed::new(file.try_clone().unwrap()).is_err());
        fcntl_add_seals(&file, SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL)
            .unwrap();
        a.send(Payload::Shared(Sealed::new(file).unwrap())).await.unwrap();
        let frame = a.receive().await.unwrap().unwrap();
        let Payload::Bytes(data) = &*frame else { panic!() };
        assert_eq!(data.as_ref(), ino.to_be_bytes());
        assert!(a.receive().await.unwrap().is_none());
        a.finish().unwrap();
        tokio::task::spawn_blocking(move || child.wait()).await.unwrap().unwrap()
    })
    .await;
    std::fs::remove_file(&path).unwrap();
    assert!(result.unwrap().success());
}
