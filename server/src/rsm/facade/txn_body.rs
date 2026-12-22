//! The binary transaction body (`"QTB1"`), opened and written in one place:
//! the HTTP edge charges its KV rider (`handlers/raft.rs`), the router cuts it
//! between raft groups (`groups/nsroute.rs`), the facade runs it
//! (`real/txn.rs`).
//!
//! ```text
//! "QTB1" | u8 flags | u32 len, head | the groups
//!
//! the groups: u32 n | per group: u16 len, queue | u16 len, partition
//!                                | u32 count | u32 z_len | z
//! ```
//!
//! Every number is little-endian. The head is the JSON body without its
//! pushes; the groups are the pushes, as the client's own frames
//! (`crate::frames`), compressed by the client as ONE zstd frame per group. A
//! framed push body (`real::PUSH_BINARY_FRAMES`) carries its groups in the
//! same layout.
//!
//! Nothing here inflates a group.

/// First bytes of a binary transaction body.
const MAGIC: &[u8] = b"QTB1";
/// Flag: the answer leaves out the pushes' and the acks' results and counts
/// them; the riders' results stay, with their flat indices.
const SHORT: u8 = 2;

/// A transaction's body: JSON, or the binary form with its groups unread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TxnBody<'a> {
    /// The JSON: the whole body, or the binary body's head.
    pub head: &'a [u8],
    pub binary: Option<Binary<'a>>,
}

/// What a binary body holds besides its head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Binary<'a> {
    pub flags: u8,
    groups: &'a [u8],
}

impl<'a> Binary<'a> {
    /// Its groups, with nothing after them.
    pub fn groups(&self) -> Result<Vec<FrameGroup<'a>>, String> {
        match frame_groups(self.groups)? {
            (groups, []) => Ok(groups),
            _ => Err("bytes after the last group".into()),
        }
    }
}

impl<'a> TxnBody<'a> {
    pub fn open(raw: &'a [u8]) -> Result<TxnBody<'a>, String> {
        let Some(b) = raw.strip_prefix(MAGIC) else {
            return Ok(TxnBody {
                head: raw,
                binary: None,
            });
        };
        let mut at = 0usize;
        let flags = take(b, &mut at, 1)?[0];
        if flags & !SHORT != 0 {
            return Err("unknown flags".into());
        }
        let n = take_u32(b, &mut at)?;
        let head = take(b, &mut at, n)?;
        Ok(TxnBody {
            head: if head.is_empty() { b"{}" } else { head },
            binary: Some(Binary {
                flags,
                groups: &b[at..],
            }),
        })
    }

    /// Whether the answer counts the pushes and the acks ([`SHORT`]).
    pub fn short(&self) -> bool {
        self.binary.is_some_and(|b| b.flags & SHORT != 0)
    }
}

/// The binary body of a head and of groups, each as [`FrameGroup::bytes`].
pub(crate) fn write(flags: u8, head: &[u8], groups: &[&[u8]]) -> Vec<u8> {
    let bytes: usize = groups.iter().map(|g| g.len()).sum();
    let mut out = Vec::with_capacity(MAGIC.len() + 1 + 4 + head.len() + 4 + bytes);
    out.extend_from_slice(MAGIC);
    out.push(flags);
    out.extend_from_slice(&(head.len() as u32).to_le_bytes());
    out.extend_from_slice(head);
    out.extend_from_slice(&(groups.len() as u32).to_le_bytes());
    for g in groups {
        out.extend_from_slice(g);
    }
    out
}

/// One group of client-built frames, as the wire carries it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FrameGroup<'a> {
    pub queue: &'a str,
    pub partition: &'a str,
    /// Its messages.
    pub count: usize,
    /// Its frames as the client compressed them: one zstd frame.
    pub z: &'a [u8],
    /// The whole group as it came, to be sent on as it is.
    pub bytes: &'a [u8],
}

/// The groups `body` starts with, and what follows the last one.
pub(crate) fn frame_groups(body: &[u8]) -> Result<(Vec<FrameGroup<'_>>, &[u8]), String> {
    let mut at = 0usize;
    let n = take_u32(body, &mut at)?;
    let mut groups = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        let start = at;
        let queue = take_name(body, &mut at, "queue")?;
        let partition = take_name(body, &mut at, "partition")?;
        let count = take_u32(body, &mut at)?;
        let z_len = take_u32(body, &mut at)?;
        let z = take(body, &mut at, z_len)?;
        groups.push(FrameGroup {
            queue,
            partition,
            count,
            z,
            bytes: &body[start..at],
        });
    }
    Ok((groups, &body[at..]))
}

/// The next `n` bytes of `b` at `*at`.
pub(crate) fn take<'a>(b: &'a [u8], at: &mut usize, n: usize) -> Result<&'a [u8], String> {
    let s = at
        .checked_add(n)
        .and_then(|end| b.get(*at..end))
        .ok_or_else(|| "truncated".to_string())?;
    *at += n;
    Ok(s)
}

fn take_u16(b: &[u8], at: &mut usize) -> Result<usize, String> {
    Ok(u16::from_le_bytes(take(b, at, 2)?.try_into().expect("2 bytes")) as usize)
}

pub(crate) fn take_u32(b: &[u8], at: &mut usize) -> Result<usize, String> {
    Ok(u32::from_le_bytes(take(b, at, 4)?.try_into().expect("4 bytes")) as usize)
}

/// A name behind its length; `what` is the refusal when it is not UTF-8.
fn take_name<'a>(b: &'a [u8], at: &mut usize, what: &str) -> Result<&'a str, String> {
    let n = take_u16(b, at)?;
    std::str::from_utf8(take(b, at, n)?).map_err(|_| what.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group(queue: &str, partition: &str, count: u32, z: &[u8]) -> Vec<u8> {
        let mut g = Vec::new();
        for name in [queue, partition] {
            g.extend_from_slice(&(name.len() as u16).to_le_bytes());
            g.extend_from_slice(name.as_bytes());
        }
        g.extend_from_slice(&count.to_le_bytes());
        g.extend_from_slice(&(z.len() as u32).to_le_bytes());
        g.extend_from_slice(z);
        g
    }

    #[test]
    fn a_json_body_is_its_own_head() {
        let body = TxnBody::open(b"{\"operations\":[]}").unwrap();
        assert_eq!(body.head, b"{\"operations\":[]}");
        assert_eq!((body.binary, body.short()), (None, false));
        // Too short to be the magic: the JSON parser refuses it.
        assert_eq!(TxnBody::open(b"QTB").unwrap().head, b"QTB");
    }

    #[test]
    fn a_binary_body_reads_back_as_it_was_written() {
        let (a, b) = (group("orders", "p1", 2, b"zz"), group("é", "", 0, b""));
        for (flags, short) in [(0u8, false), (SHORT, true)] {
            let raw = write(flags, b"{\"kv\":[]}", &[&a, &b]);
            let body = TxnBody::open(&raw).unwrap();
            assert_eq!((body.head, body.short()), (&b"{\"kv\":[]}"[..], short));
            let binary = body.binary.unwrap();
            assert_eq!(binary.flags, flags);
            assert_eq!(
                binary.groups().unwrap(),
                [
                    FrameGroup {
                        queue: "orders",
                        partition: "p1",
                        count: 2,
                        z: b"zz",
                        bytes: &a,
                    },
                    FrameGroup {
                        queue: "é",
                        partition: "",
                        count: 0,
                        z: b"",
                        bytes: &b,
                    },
                ]
            );
        }
        // No head: an empty object, so that every reader parses the same JSON.
        assert_eq!(TxnBody::open(&write(0, b"", &[])).unwrap().head, b"{}");
    }

    /// Cut anywhere, or with one byte more, a binary body is refused by the
    /// envelope or by its groups, never read short.
    #[test]
    fn a_body_cut_short_or_with_bytes_left_is_refused() {
        let raw = write(0, b"{}", &[&group("q", "p", 1, b"zz")]);
        let read = |raw: &[u8]| {
            let binary = TxnBody::open(raw)?.binary.expect("binary");
            binary.groups().map(|g| g.len())
        };
        assert_eq!(read(&raw), Ok(1));
        for n in MAGIC.len()..raw.len() {
            assert_eq!(read(&raw[..n]), Err("truncated".into()), "{n} bytes");
        }
        let more = [&raw[..], b"x"].concat();
        assert_eq!(read(&more), Err("bytes after the last group".into()));
        let mut unknown = raw.clone();
        unknown[MAGIC.len()] = 1;
        assert_eq!(read(&unknown), Err("unknown flags".into()));
        for (at, what) in [(1, "queue"), (2, "partition")] {
            let mut g = group("q", "p", 1, b"zz");
            g[at * 3 - 1] = 0xff;
            assert_eq!(read(&write(0, b"{}", &[&g])), Err(what.into()));
        }
        // A length that would overflow the position.
        let mut long = raw.clone();
        long[MAGIC.len() + 1..MAGIC.len() + 5].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(read(&long), Err("truncated".into()));
    }
}
