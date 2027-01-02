//! Sends content beside everything else, so that lists and changes don't wait
//! for it, over several connections.

use crate::files::Shared;
use crate::line::MOST;
use crate::sync::{next_message, next_piece};
use holdall_core::parts::PART;
use holdall_core::protocol::{Content, Request};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

/// Sent in one message, because all of it is lost when the connection breaks.
/// Enough for one part of a file.
const MAX_MESSAGE: usize = PART as usize;
/// Between two measurements of the queue.
const MEASURE: Duration = Duration::from_millis(100);

/// What is on its way or waits for a connection.
#[derive(Default)]
pub(crate) struct Uploads {
    /// In how many messages.
    contents: BTreeMap<Content, usize>,
    messages: usize,
    /// Something has arrived or failed, so there may be more to do.
    pub(crate) changed: bool,
    /// Why the last message has failed.
    pub(crate) problem: Option<String>,
}

fn contents(message: &[Request]) -> Vec<Content> {
    let part = |request: &Request| match request {
        Request::Part { content, .. } => Some(*content),
        _ => None,
    };
    let mut contents: Vec<Content> = message.iter().filter_map(part).collect();
    contents.dedup();
    contents
}

impl Uploads {
    /// How many bytes to prepare. One more message than are sent at once, so that
    /// there is always a next one.
    pub(crate) fn space(&self, at_once: usize) -> u64 {
        (at_once + 1).saturating_sub(self.messages) as u64 * PART
    }

    /// Takes the parts of files out of `requests` and returns messages with them.
    fn take(&mut self, requests: &mut Vec<Request>) -> Vec<Vec<Request>> {
        if !requests.iter().any(|r| matches!(r, Request::Offer { .. } | Request::Part { .. })) {
            // What has failed isn't needed any more.
            self.problem = None;
        }
        let mut last = None;
        let belongs_to_parts = |request: &mut Request| match request {
            Request::Part { content, .. } => {
                last = Some(*content);
                true
            }
            Request::Offer { content } => last == Some(*content),
            _ => false,
        };
        let parts: Vec<Request> = requests.extract_if(.., belongs_to_parts).collect();
        let mut parts = parts.into_iter().peekable();
        let mut messages = Vec::new();
        while parts.peek().is_some() {
            let mut message = next_message(&mut parts, MAX_MESSAGE);
            self.drop_early_questions(&mut message);
            for content in contents(&message) {
                *self.contents.entry(content).or_default() += 1;
            }
            if !message.is_empty() {
                self.messages += 1;
                messages.push(message);
            }
        }
        self.drop_early_questions(requests);
        messages
    }

    /// The server would say that parts are missing that are still on their way,
    /// and they would be sent again. `Client` asks again later.
    fn drop_early_questions(&self, requests: &mut Vec<Request>) {
        requests.retain(|r| !matches!(r, Request::Offer { content } if self.contents.contains_key(content)));
    }

    fn remove(&mut self, contents: Vec<Content>) {
        for content in contents {
            let messages = self.contents.get_mut(&content).expect("counted in `take`");
            *messages -= 1;
            if *messages == 0 {
                self.contents.remove(&content);
            }
        }
        self.messages -= 1;
        self.changed = true;
    }
}

impl Shared {
    /// Takes the parts of files out of `requests` and sends them in the background.
    pub(crate) fn send_beside(&self, requests: &mut Vec<Request>) {
        let messages = self.lock().uploads.take(requests);
        messages.into_iter().for_each(|message| self.outbox.add(message));
    }

    fn send_content(&self) {
        let message = self.outbox.next();
        let contents = contents(&message);
        let place = self.remote.uploads.enter(|| false);
        let transfer = self.remote.transfer();
        let start = Instant::now();
        let mut rest = message.into_iter().peekable();
        let mut problem = None;
        while rest.peek().is_some() && problem.is_none() {
            let start = Instant::now();
            problem = self.send(next_piece(&mut rest, self.remote.uploads.piece())).err();
            if problem.is_none() {
                self.remote.uploads.succeeded(start.elapsed());
            }
        }
        drop(transfer);
        if problem.is_some() {
            let rest = self.remote.uploads.failed(start);
            drop(place);
            self.lock().uploads.problem = problem;
            self.remote.rest(&mut self.remote.retry(rest, rest));
        } else {
            drop(place);
            self.lock().uploads.problem = None;
        }
        self.lock().uploads.remove(contents);
        self.changed.notify_all();
    }

    pub(crate) fn send_contents_in_background(self: &Arc<Self>) {
        for _ in 0..MOST {
            let shared = self.clone();
            thread::spawn(move || {
                while !shared.ended.load(Ordering::Relaxed) {
                    shared.send_content();
                }
            });
        }
        let shared = self.clone();
        thread::spawn(move || {
            while !shared.ended.load(Ordering::Relaxed) {
                shared.remote.measure_queue();
                thread::sleep(MEASURE);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LARGE: Content = Content { hash: [1; 32], size: 4 * PART };

    fn part(content: Content, offset: u64, len: u64) -> Request {
        Request::Part { content, offset, bytes: vec![0; len as usize] }
    }

    fn small(n: u8) -> [Request; 2] {
        let content = Content { hash: [n; 32], size: 1000 };
        [part(content, 0, 1000), Request::Offer { content }]
    }

    /// An answer while parts are still on their way would call them missing.
    #[test]
    fn the_server_is_asked_once_everything_has_arrived() {
        let mut uploads = Uploads::default();
        let offer = || Request::Offer { content: LARGE };
        let other = Request::Offer { content: Content { hash: [9; 32], size: 5 } };
        let feed = Request::Feed { since: 1 };
        let mut requests = vec![feed.clone(), part(LARGE, 0, PART), part(LARGE, PART, PART), offer(), other.clone()];
        let sent = uploads.take(&mut requests);
        assert_eq!(sent, [[part(LARGE, 0, PART)], [part(LARGE, PART, PART)]]);
        assert_eq!(requests, [feed, other], "sent here and there");
        assert!(uploads.messages > 0 && !uploads.changed);

        // `Client` asks again every time until it has an answer.
        for message in sent {
            let mut requests = vec![offer()];
            assert_eq!(uploads.take(&mut requests).len(), 0);
            assert_eq!(requests.len(), 0, "asked too early");
            uploads.remove(contents(&message));
            assert!(uploads.changed, "nobody goes on");
        }
        assert_eq!(uploads.messages, 0);
        let mut requests = vec![offer()];
        uploads.take(&mut requests);
        assert_eq!(requests, [offer()]);
    }

    #[test]
    fn small_files_go_together_with_their_questions() {
        let mut uploads = Uploads::default();
        let mut requests: Vec<Request> = [small(1), small(2), small(3)].concat();
        let all = requests.clone();
        let sent = uploads.take(&mut requests);
        assert_eq!(sent, [all]);
        assert_eq!(requests.len(), 0);
        uploads.remove(contents(&sent[0]));
        assert!(uploads.messages == 0 && uploads.contents.is_empty());

        // The rest of a large file doesn't ask for the part before.
        let mut requests = vec![part(LARGE, 0, PART), part(LARGE, PART, 10), Request::Offer { content: LARGE }];
        requests.extend(small(1));
        let sent = uploads.take(&mut requests);
        assert_eq!(sent, [vec![part(LARGE, 0, PART)], [vec![part(LARGE, PART, 10)], small(1).into()].concat()]);
    }

    /// Otherwise the status would say "Not connected" for ever after the user has
    /// deleted the file.
    #[test]
    fn a_problem_ends_when_nothing_has_to_be_sent() {
        let mut uploads = Uploads { problem: Some("offline".into()), ..Uploads::default() };
        uploads.take(&mut vec![Request::Feed { since: 1 }, Request::Offer { content: LARGE }]);
        uploads.take(&mut vec![part(LARGE, 0, PART)]);
        assert!(uploads.problem.is_some());
        uploads.take(&mut vec![Request::Feed { since: 1 }]);
        assert!(uploads.problem.is_none());
    }

    #[test]
    fn there_is_always_one_more_message_than_can_be_sent() {
        let mut uploads = Uploads::default();
        assert_eq!(uploads.space(1), 2 * PART);
        uploads.take(&mut vec![part(LARGE, 0, PART), part(LARGE, PART, PART)]);
        assert_eq!(uploads.space(1), 0);
        assert_eq!(uploads.space(8), 7 * PART);
        // The queue may have become shorter meanwhile.
        uploads.take(&mut vec![part(LARGE, 2 * PART, PART)]);
        assert_eq!(uploads.space(1), 0);
    }
}
