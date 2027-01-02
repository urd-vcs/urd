//! Calls of one kind to one store node, merged while others of that kind are on their way.
//!
//! A repository's writes come many at once: a commit puts its contents together, then sets
//! their records together, each an object or a record of its own. Sent one call each, they
//! cost a call of HTTP/2 each on every owner, and a transaction each on its store. So the
//! calls that can be merged wait in a lane, one lane for each store node, repository and
//! kind of call. Up to [`SENDING`] merged calls of a lane are on their way at once, each
//! taking what waits when it leaves, up to [`FRAMES`] frames of [`BYTES`] at most, or
//! [`IDS`] ids, or [`MAX_RECORDS_READ`] records. A call alone in its lane leaves at once.
//!
//! Each caller gets the answer its own call would have had:
//!
//! - puts of objects, questions of whether objects are held, and reads of records answer
//!   each frame, id or key in order, so the merged answer is cut back at the same places;
//! - records committed answer each record in order unless one is refused or fails, after
//!   which each call is sent again alone. A record the merged call committed is then
//!   answered the same, as if another writer had committed it; a commit's writer asks only
//!   whether its records are durable, which they are either way.
//!
//! Reads of objects are not merged: their answers may be as large as a call may carry. Nor
//! are records set provisional: a writer learns from its decider's answer whether it set a
//! record or found it set, and a merged call that failed half way would leave it unable to
//! tell.
//! A call that fails fails for every caller in it.
//!
//! # Why a crash at any point is safe
//!
//! Merging changes what is sent, not what is kept: a store node applies a merged call as
//! it would the calls one after the other, and a caller is answered only once its node
//! answered. A crash of this node drops the calls waiting, whose callers then fail with
//! it; one of a store node fails the merged call for every caller, as it would each call.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use tokio::sync::oneshot;
use urd_replica::message::{Request, Response};
use urd_replica::{NodeId, RepoKey, Unreachable};
use urd_store::{MAX_RECORDS_READ, Namespace, StoreError};

/// The merged calls of a lane on their way at once.
pub(crate) const SENDING: usize = 4;

/// The frames of a merged put, at most.
pub(crate) const FRAMES: usize = 1024;

/// The bytes of the frames of a merged put, at most: one frame larger leaves alone.
pub(crate) const BYTES: usize = 8 << 20;

/// The ids of a merged question of whether objects are held, at most.
pub(crate) const IDS: usize = 4096;

/// The calls that are merged, each kind in lanes of its own.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    /// Puts of objects in a namespace, with a hint for the same owner or none.
    Put(Namespace, Option<NodeId>),
    /// Questions of whether objects of a namespace are held.
    Has(Namespace),
    /// Records committed.
    Commit,
    /// Reads of records.
    GetRecords,
}

/// A lane: the calls of one kind to one store node for one repository.
type Lane = (NodeId, RepoKey, Kind);

/// Where the answer of a call goes.
type Answer = oneshot::Sender<Result<Response, Unreachable>>;

/// A call waiting in its lane, and where its answer goes.
struct Waiting {
    request: Request,
    answer: Answer,
}

/// The calls waiting in a lane, and its merged calls on their way.
#[derive(Default)]
struct Queue {
    waiting: Vec<Waiting>,
    sending: usize,
}

/// The lanes of a transport.
#[derive(Default)]
pub(crate) struct Lanes {
    lanes: Mutex<BTreeMap<Lane, Queue>>,
}

/// What a batch taken from a lane is: the merged request, and for each call in it, where
/// its answer goes and how many frames, ids or records it asked of the merged answer.
pub(crate) struct Batch {
    /// The merged request.
    pub(crate) request: Request,
    calls: Vec<(Request, usize, Answer)>,
}

/// What a caller does with its call: wait for its answer, and maybe start the sending of
/// its lane first.
pub(crate) struct Queued {
    /// Where the answer comes.
    pub(crate) answer: oneshot::Receiver<Result<Response, Unreachable>>,
    /// The lane to start sending, if none of its merged calls was on its way.
    pub(crate) start: Option<LaneKey>,
}

/// A lane, as handed to the task that sends its merged calls.
pub(crate) struct LaneKey(Lane);

impl Lanes {
    /// Puts `request`, a call to `node`, in its lane, if its kind is merged: gives it back
    /// otherwise.
    pub(crate) fn queue(&self, node: NodeId, request: Request) -> Result<Queued, Request> {
        let Some(lane) = lane_of(node, &request) else {
            return Err(request);
        };
        let (answer, receiver) = oneshot::channel();
        let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
        let queue = lanes.entry(lane.clone()).or_default();
        queue.waiting.push(Waiting { request, answer });
        let start = (queue.sending < SENDING).then(|| {
            queue.sending += 1;
            LaneKey(lane)
        });
        Ok(Queued {
            answer: receiver,
            start,
        })
    }

    /// The next batch of `lane`, or `None` once it waits for nothing: the sending of that
    /// lane then ends.
    pub(crate) fn take(&self, lane: &LaneKey) -> Option<Batch> {
        let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
        let queue = lanes.get_mut(&lane.0)?;
        if queue.waiting.is_empty() {
            queue.sending -= 1;
            if queue.sending == 0 {
                lanes.remove(&lane.0);
            }
            return None;
        }
        let (mut size, mut count) = (0, 0);
        let taken = queue.waiting.iter().take_while(|waiting| {
            let (items, bytes) = measure(&waiting.request);
            let fits = count == 0 || (count + items <= limit(&lane.0.2) && size + bytes <= BYTES);
            if fits {
                (count, size) = (count + items, size + bytes);
            }
            fits
        });
        let taken = taken.count();
        Some(merge(queue.waiting.drain(..taken).collect()))
    }
}

impl LaneKey {
    /// The store node the lane goes to.
    pub(crate) fn node(&self) -> NodeId {
        self.0.0
    }
}

impl Batch {
    /// Whether the batch holds more than one call.
    #[cfg(test)]
    fn merged(&self) -> bool {
        self.calls.len() > 1
    }

    /// Hands each caller its part of `answer`, the merged call's. Gives back the calls to
    /// send again alone, each with where its answer goes: those of records set, when one
    /// was refused or failed.
    pub(crate) fn answer(self, answer: Result<Response, Unreachable>) -> Vec<(Request, Answer)> {
        let total: usize = self.calls.iter().map(|(_, count, _)| count).sum();
        let mut parts = match answer {
            Ok(Response::Put(answers)) if answers.len() == total => Parts::Put(answers.into_iter()),
            Ok(Response::Held(held)) if held.len() == total => Parts::Held(held.into_iter()),
            Ok(Response::Records(values)) if values.len() == total => {
                Parts::Records(values.into_iter())
            }
            Ok(Response::Set(Ok(done))) if done.len() == total => Parts::Set(done.into_iter()),
            Ok(Response::Set(_)) if self.calls.len() > 1 => {
                return self
                    .calls
                    .into_iter()
                    .map(|(request, _, to)| (request, to))
                    .collect();
            }
            other => Parts::Same(other),
        };
        for (_, count, to) in self.calls {
            let _ = to.send(parts.next(count));
        }
        Vec::new()
    }
}

/// The merged answer, cut back into each call's.
enum Parts {
    Put(std::vec::IntoIter<Result<urd_store::Put, StoreError>>),
    Held(std::vec::IntoIter<bool>),
    Records(std::vec::IntoIter<Option<urd_replica::Held>>),
    Set(std::vec::IntoIter<urd_store::SetOnce>),
    Same(Result<Response, Unreachable>),
}

impl Parts {
    /// The answer of the next call, of `count` frames, ids or records.
    fn next(&mut self, count: usize) -> Result<Response, Unreachable> {
        Ok(match self {
            Self::Put(all) => Response::Put(all.take(count).collect()),
            Self::Held(all) => Response::Held(all.take(count).collect()),
            Self::Records(all) => Response::Records(all.take(count).collect()),
            Self::Set(all) => Response::Set(Ok(all.take(count).collect())),
            Self::Same(answer) => return answer.clone(),
        })
    }
}

/// The lane of `request`, a call to `node`, if its kind is merged.
fn lane_of(node: NodeId, request: &Request) -> Option<Lane> {
    let (repo, kind) = match request {
        Request::Put { repo, ns, hint, .. } => (repo, Kind::Put(ns.clone(), *hint)),
        Request::Has { repo, ns, .. } => (repo, Kind::Has(ns.clone())),
        Request::SetRecords {
            repo,
            provisional: false,
            ..
        } => (repo, Kind::Commit),
        Request::GetRecords { repo, .. } => (repo, Kind::GetRecords),
        _ => return None,
    };
    Some((node, *repo, kind))
}

/// How many frames, ids or records a lane's merged call takes at most.
fn limit(kind: &Kind) -> usize {
    match kind {
        Kind::Put(..) => FRAMES,
        Kind::Has(_) => IDS,
        Kind::Commit | Kind::GetRecords => MAX_RECORDS_READ,
    }
}

/// The frames, ids or records of `request`, and their bytes.
fn measure(request: &Request) -> (usize, usize) {
    match request {
        Request::Put { frames, .. } => (frames.len(), frames.iter().map(|f| f.len()).sum()),
        Request::Has { ids, .. } => (ids.len(), ids.len() * 32),
        Request::SetRecords { records, .. } => (
            records.len(),
            records.iter().map(|(k, v)| k.len() + v.len()).sum(),
        ),
        Request::GetRecords { keys, .. } => (keys.len(), keys.iter().map(Vec::len).sum()),
        _ => (1, 0),
    }
}

/// The merged request of `taken`, calls of one lane, in their order.
fn merge(taken: Vec<Waiting>) -> Batch {
    let mut calls = Vec::with_capacity(taken.len());
    let mut merged: Option<Request> = None;
    for Waiting { request, answer } in taken {
        let count = measure(&request).0;
        merged = Some(match merged {
            None => request.clone(),
            Some(into) => join(into, &request),
        });
        calls.push((request, count, answer));
    }
    Batch {
        request: merged.unwrap_or(Request::Hints),
        calls,
    }
}

/// `into` with the frames, ids or records of `more`, a call of the same lane, after its
/// own.
fn join(into: Request, more: &Request) -> Request {
    match (into, more) {
        (
            Request::Put {
                repo,
                ns,
                mut frames,
                hint,
            },
            Request::Put { frames: more, .. },
        ) => {
            frames.extend(more.iter().cloned());
            Request::Put {
                repo,
                ns,
                frames,
                hint,
            }
        }
        (Request::Has { repo, ns, mut ids }, Request::Has { ids: more, .. }) => {
            ids.extend_from_slice(more);
            Request::Has { repo, ns, ids }
        }
        (
            Request::SetRecords {
                repo,
                mut records,
                provisional,
            },
            Request::SetRecords { records: more, .. },
        ) => {
            records.extend(more.iter().cloned());
            Request::SetRecords {
                repo,
                records,
                provisional,
            }
        }
        (Request::GetRecords { repo, mut keys }, Request::GetRecords { keys: more, .. }) => {
            keys.extend(more.iter().cloned());
            Request::GetRecords { repo, keys }
        }
        (into, _) => into,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn put(bytes: &[u8]) -> Request {
        Request::Put {
            repo: RepoKey::from_bytes([1; 16]),
            ns: Namespace::Public,
            frames: vec![Arc::from(bytes)],
            hint: None,
        }
    }

    fn node() -> NodeId {
        NodeId::new(7).unwrap()
    }

    #[test]
    fn calls_that_wait_behind_others_leave_merged_and_get_their_own_answers() {
        let lanes = Lanes::default();
        let mut answers = Vec::new();
        let mut started = Vec::new();
        for n in 0..6u8 {
            let queued = lanes.queue(node(), put(&[n])).ok().unwrap();
            answers.push(queued.answer);
            started.extend(queued.start);
        }
        assert_eq!(started.len(), SENDING, "a sending for each free place");
        let batch = lanes.take(&started[0]).unwrap();
        assert!(batch.merged());
        let Request::Put { frames, .. } = &batch.request else {
            panic!("not a put");
        };
        assert_eq!(frames.len(), 6);
        let done = (0..6)
            .map(|n| {
                if n == 2 {
                    Err(StoreError::failed("the third"))
                } else {
                    Ok(urd_store::Put::Stored)
                }
            })
            .collect();
        assert!(batch.answer(Ok(Response::Put(done))).is_empty());
        for (n, mut answer) in answers.into_iter().enumerate() {
            let Ok(Ok(Response::Put(mine))) = answer.try_recv() else {
                panic!("no answer for call {n}");
            };
            assert_eq!(mine.len(), 1);
            assert_eq!(mine[0].is_err(), n == 2, "call {n}");
        }
        for lane in &started {
            assert!(lanes.take(lane).is_none());
        }
        assert!(lanes.lanes.lock().unwrap().is_empty(), "the lane ends");
    }

    /// A call that sets the record `key`, provisional if `provisional`.
    fn set(key: &[u8], provisional: bool) -> Request {
        Request::SetRecords {
            repo: RepoKey::from_bytes([1; 16]),
            records: vec![(key.to_vec(), b"v".to_vec())],
            provisional,
        }
    }

    #[test]
    fn records_committed_are_sent_again_alone_when_one_is_refused() {
        let lanes = Lanes::default();
        let first = lanes.queue(node(), set(b"a", false)).ok().unwrap();
        let _second = lanes.queue(node(), set(b"b", false)).ok().unwrap();
        let batch = lanes.take(first.start.as_ref().unwrap()).unwrap();
        assert!(batch.merged());
        let refused = Err(StoreError::failed("refused"));
        let again = batch.answer(Ok(Response::Set(refused)));
        assert_eq!(again.len(), 2, "each call again, alone");
    }

    #[test]
    fn records_set_provisional_are_not_merged() {
        let lanes = Lanes::default();
        assert!(lanes.queue(node(), set(b"a", true)).is_err());
    }

    #[test]
    fn a_put_past_the_bytes_of_a_batch_leaves_in_the_next() {
        let lanes = Lanes::default();
        let big = vec![0; BYTES - 10];
        let first = lanes.queue(node(), put(&big)).ok().unwrap();
        let _second = lanes.queue(node(), put(&[0; 20])).ok().unwrap();
        let lane = first.start.unwrap();
        assert!(!lanes.take(&lane).unwrap().merged());
        assert!(!lanes.take(&lane).unwrap().merged());
    }

    #[test]
    fn reads_of_objects_are_not_merged() {
        let lanes = Lanes::default();
        let get = Request::Get {
            repo: RepoKey::from_bytes([1; 16]),
            ns: Namespace::Public,
            ids: Vec::new(),
        };
        assert!(lanes.queue(node(), get).is_err());
    }
}
