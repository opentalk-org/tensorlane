use tl_net::Credit;

#[test]
fn flow_control_requires_frame_and_byte_credit_together() {
    let mut window = Credit { frames: 2, bytes: 42 };
    assert!(!window.reserve(43));
    assert!(window.reserve(40));
    assert_eq!(window, Credit { frames: 1, bytes: 2 });
    assert!(window.reserve(1));
    assert!(!window.reserve(1));
    assert_eq!(window, Credit { frames: 0, bytes: 1 });
}
