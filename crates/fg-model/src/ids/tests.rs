use super::*;

fn check<T: FromStr + fmt::Display + PartialEq + fmt::Debug>(id: T, text: &str) {
    assert_eq!(
        (id.to_string(), text.parse::<T>().ok()),
        (text.into(), Some(id))
    );
}

#[test]
fn id_formats_round_trip() {
    check(JobId(7), "job-7");
    check(JobId(10), "job-10");
    check(CallId(3), "call-3");
    check(GenId(4), "g4");
    check(FileName::Fragment(FileId(16)), "f16");
    check(FileName::Cells(FileId(17)), "c17");
    for s in "job- job-07 job-+7 job--1 call-x g f x16 f1. c-1".split(' ') {
        let (job, call) = (s.parse::<JobId>().is_ok(), s.parse::<CallId>().is_ok());
        let (generation, file) = (s.parse::<GenId>().is_ok(), s.parse::<FileName>().is_ok());
        assert!(!(job || call || generation || file), "{s}");
    }
    assert!(JobId(9) < JobId(10) && FileId(9) < FileId(10) && GenId(1) < GenId(2));
    let addr = RowAddr::new(FileId(16), 5);
    let parts = (addr.file(), addr.offset(), u64::from(addr));
    assert_eq!(parts, (FileId(16), 5, 16 << 32 | 5));
    assert!(RowAddr::new(FileId(1), 0) > RowAddr::new(FileId(0), u32::MAX));
}
