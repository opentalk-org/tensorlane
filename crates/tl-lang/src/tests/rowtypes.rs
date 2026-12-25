use crate::row_types;
use tl_source::InMemoryVfs;

#[test]
fn row_types_say_what_a_client_reads() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "flow.tlane",
        "type Word { text: str, at: timestamp }
         type Clip { id: int, class: str?, words: list[Word], sound: blob?, vector: tensor[f32, 4] }
         type Fault { ok: bool }
         type Outcome = Clip | Fault",
    );
    let types = |language| row_types(&repo, language).unwrap();
    let typescript = types("typescript");
    for line in [
        "export interface Clip {\n  id: number | bigint\n  class: string | null\n  words: Array<Word>\n",
        "  sound: FileRef | Uint8Array | null\n  vector: Array<number>\n}",
        "  at: string\n",
        "export type Outcome = Clip | Fault\n",
    ] {
        assert!(typescript.contains(line), "{typescript}");
    }
    let rust = types("rust");
    for line in [
        "pub struct Clip {\n    pub id: i64,\n    pub class: Option<String>,\n",
        "Option<tl_client::File>",
        "    Fault(Fault),\n",
    ] {
        assert!(rust.contains(line), "{rust}");
    }
    // `class` names no field in Python.
    assert!(row_types(&repo, "python").unwrap_err().to_string().contains("class"));
    assert!(row_types(&repo, "cobol").unwrap_err().to_string().contains("cobol"));
}
