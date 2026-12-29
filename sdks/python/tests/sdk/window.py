"""The calls that span projects, against a `tl ui --scan`."""

from tensorlane import sdk


def spanning(db, window, several, **_):
    if window is None:
        return
    (listed,) = window.projects()
    # The token that the project takes opens it, also a narrow one, which lists no project.
    made = db.tokens.create("sdk narrow", allow={"read": ["sdk.tlane:result"]})
    narrow = several(["tl_wrong", made["secret"]]).project(listed["name"])
    assert narrow.permissions() == ["read"]
    db.tokens.revoke(made["token"]["id"])
    while (found := window.search("clips"))["pending"]:
        pass
    assert isinstance(found["results"], list) and found["failed"] == [], found
    assert isinstance(window.dependencies(), dict)
    assert isinstance(window.impact(listed["name"]), dict)
    assert window.screen.tabs() == []
    try:
        window.screen.state()
    except sdk.NotFound:
        return
    raise AssertionError("a state without an open tab")
