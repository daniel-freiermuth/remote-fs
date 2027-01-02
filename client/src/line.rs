//! Keeps the queue in front of the connection short.
//!
//! Whatever is sent at once waits in the slowest router on the way, and
//! everything after it waits behind. So what nobody waits for only fills a
//! short queue, which costs no speed. What a program waits for goes at once.
//! Both directions have their own queue.

use holdall_core::parts::PART;
use std::collections::BTreeSet;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// Parts of files under way at once, unless programs wait for more. TCP takes
/// every lost packet for a jam, and the connection slows down; the others go on.
/// Enough for 100 MB/s with 50 ms there and back.
pub(crate) const MOST: usize = 24;
/// How much of a part is sent at once, at first and at least. At 10 KB/s, everything
/// else would wait 25 s for a whole one. With less than this, asking for each piece
/// would cost a tenth of the speed.
const PIECE: usize = 16 * 1024;
/// If the queue is that long although only one part is under way, the pieces
/// are too large.
const TOO_LONG: Duration = Duration::from_secs(1);
/// Without any queue, every connection answers sooner, also over satellites. If
/// even the first measurement takes longer, it was already in the queue.
const LONGEST_TRIP: Duration = Duration::from_secs(1);
const FIRST_READS: usize = 2;
const FIRST_UPLOADS: usize = 1;
/// How long the queue may be.
const LONGEST_QUEUE: Duration = Duration::from_millis(300);
/// After a failure. Then more and more.
const FIRST_REST: Duration = Duration::from_millis(100);
const LONGEST_REST: Duration = Duration::from_secs(5);

pub(crate) struct Line {
    queue: Mutex<Queue>,
    /// Someone may go, or a program has begun to wait for something.
    changed: Condvar,
    /// Whoever comes first goes first, unlike with the one of `std`.
    turns: tokio::sync::Mutex<()>,
}

struct Queue {
    /// The size while nothing is known about the connection.
    first: usize,
    /// As many as the queue should have.
    size: usize,
    /// How much of a part goes at once.
    piece: usize,
    running: usize,
    /// Those of them that nobody waited for.
    ahead: usize,
    /// In the order they came.
    waiting: BTreeSet<u64>,
    next: u64,
    /// The shortest time until an answer began, so without any queue.
    fastest: Duration,
    /// How long the queue was by the last measurement, if there is one.
    measured: Option<Duration>,
    /// Older requests met the longer queue from before.
    shortened: Instant,
    /// How long to wait after the last failure.
    rest: Duration,
}

impl Queue {
    fn new(first: usize) -> Self {
        Self {
            first,
            size: first,
            piece: PIECE,
            running: 0,
            ahead: 0,
            waiting: BTreeSet::new(),
            next: 0,
            fastest: LONGEST_TRIP,
            measured: None,
            shortened: Instant::now(),
            rest: Duration::ZERO,
        }
    }

    /// Several usually fail together, which counts once.
    fn failed(&mut self, sent: Instant) -> Duration {
        if sent >= self.shortened {
            self.size = 1;
            self.shortened = Instant::now();
            self.rest = (self.rest * 2).clamp(FIRST_REST, LONGEST_REST);
        }
        self.rest.max(FIRST_REST)
    }

    fn measured(&mut self, sent: Instant, took: Duration) {
        self.fastest = self.fastest.min(took);
        let queue = took.saturating_sub(self.fastest);
        self.measured = Some(queue);
        if queue > LONGEST_QUEUE && sent >= self.shortened {
            if self.size == 1 && queue > TOO_LONG {
                self.piece = (self.piece / 2).max(PIECE);
            }
            self.size = (self.size - self.size.div_ceil(4)).max(1);
            self.shortened = Instant::now();
        }
    }

    /// Something has arrived, so the queue had its full length meanwhile.
    fn grow(&mut self, took: Duration) {
        let shorter_than = |limit| self.measured.is_some_and(|queue| queue < limit);
        if self.piece < PART as usize {
            // The measurement may be from before the queue got long.
            if shorter_than(TOO_LONG / 2) && took.saturating_sub(self.fastest) < TOO_LONG {
                self.piece *= 2;
            }
        } else if shorter_than(LONGEST_QUEUE / 2) && self.running >= self.size {
            self.size = (self.size + 1).min(MOST);
        }
    }
}

/// One request under way, until it is dropped.
pub(crate) struct Place<'a> {
    line: &'a Line,
    ahead: bool,
}

impl Line {
    fn new(first: usize) -> Self {
        Self { queue: Mutex::new(Queue::new(first)), changed: Condvar::new(), turns: tokio::sync::Mutex::new(()) }
    }

    pub(crate) fn for_reads() -> Self {
        Self::new(FIRST_READS)
    }

    pub(crate) fn for_uploads() -> Self {
        Self::new(FIRST_UPLOADS)
    }

    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns when the request may be sent: at once if a program waits for it,
    /// otherwise when the queue is short enough. One always may, so that
    /// nothing waits for ever.
    pub(crate) fn enter(&self, is_awaited: impl Fn() -> bool) -> Place<'_> {
        let mut queue = self.queue();
        let number = queue.next;
        queue.next += 1;
        queue.waiting.insert(number);
        let ahead = loop {
            if is_awaited() {
                break false;
            }
            let has_space = queue.ahead == 0 || queue.running < queue.size;
            if has_space && queue.waiting.first() == Some(&number) {
                break true;
            }
            queue = self.changed.wait(queue).unwrap_or_else(PoisonError::into_inner);
        };
        queue.waiting.remove(&number);
        queue.running += 1;
        queue.ahead += usize::from(ahead);
        drop(queue);
        self.changed.notify_all();
        Place { line: self, ahead }
    }

    /// A program has begun to wait for something that may still be queued.
    pub(crate) fn hurry(&self) {
        // Whoever has just looked must be asleep first, or it would miss this.
        drop(self.queue());
        self.changed.notify_all();
    }

    /// How many requests should be under way.
    pub(crate) fn size(&self) -> usize {
        self.queue().size
    }

    /// How much of a part to send at once.
    pub(crate) fn piece(&self) -> usize {
        self.queue().piece
    }

    /// Over slow connections, large transfers send their pieces one after the other,
    /// so that only one of them is ever in front of something small.
    pub(crate) fn take_turns(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        (self.piece() == PIECE).then(|| self.turns.blocking_lock())
    }

    /// A tiny request was answered after `took`. That doesn't tell yet whether
    /// the queue has its full length.
    pub(crate) fn measured(&self, sent: Instant, took: Duration) {
        self.queue().measured(sent, took);
    }

    /// Something has arrived after `took`.
    pub(crate) fn succeeded(&self, took: Duration) {
        let mut queue = self.queue();
        queue.rest = Duration::ZERO;
        queue.grow(took);
        drop(queue);
        self.changed.notify_all();
    }

    /// Something couldn't be sent. Returns how long to wait before trying again.
    pub(crate) fn failed(&self, sent: Instant) -> Duration {
        self.queue().failed(sent)
    }

    /// Another network may be much slower or faster.
    pub(crate) fn measure_again(&self) {
        let mut queue = self.queue();
        queue.size = queue.first;
        queue.piece = PIECE;
        queue.fastest = LONGEST_TRIP;
        queue.measured = None;
        queue.shortened = Instant::now();
        queue.rest = Duration::ZERO;
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut queue = self.line.queue();
        queue.running -= 1;
        queue.ahead -= usize::from(self.ahead);
        drop(queue);
        self.line.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{RecvTimeoutError, channel};
    use std::thread;

    const SOON: Duration = Duration::from_millis(100);

    #[test]
    fn only_what_nobody_waits_for_has_to_queue() {
        let line = Line::for_reads();
        let mut places: Vec<_> = (0..FIRST_READS).map(|_| line.enter(|| false)).collect();
        let awaited = AtomicBool::new(false);
        thread::scope(|scope| {
            let (entered, others) = channel();
            for number in [1, 2] {
                let (entered, line, awaited) = (entered.clone(), &line, &awaited);
                scope.spawn(move || {
                    let place = line.enter(|| number == 2 && awaited.load(Ordering::Relaxed));
                    entered.send((number, place)).unwrap();
                });
                // Limited, in case it doesn't wait at all.
                let start = Instant::now();
                while line.queue().waiting.len() < number && start.elapsed() < Duration::from_secs(5) {
                    thread::yield_now();
                }
            }
            assert!(matches!(others.recv_timeout(SOON), Err(RecvTimeoutError::Timeout)), "the queue is full");
            // Opening a file doesn't wait for them.
            places.push(line.enter(|| true));

            // A program gets to what was only read ahead so far.
            awaited.store(true, Ordering::Relaxed);
            line.hurry();
            let (number, second) = others.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_eq!(number, 2);

            // There must be space again for the first one, counting all.
            drop(second);
            places.pop();
            assert!(others.recv_timeout(SOON).is_err());
            places.pop();
            assert_eq!(others.recv_timeout(Duration::from_secs(10)).unwrap().0, 1);
        });
        drop(places);
        let queue = line.queue();
        assert_eq!((queue.running, queue.ahead, queue.waiting.len()), (0, 0, 0));
    }

    #[test]
    fn something_nobody_waits_for_always_goes_on() {
        let line = Line::for_reads();
        let _awaited: Vec<_> = (0..MOST).map(|_| line.enter(|| true)).collect();
        let first = line.enter(|| false);
        thread::scope(|scope| {
            let second = scope.spawn(|| drop(line.enter(|| false)));
            thread::sleep(SOON);
            let went = second.is_finished();
            drop(first);
            assert!(!went, "only one may");
        });
    }

    #[test]
    fn the_queue_follows_the_connection() {
        let ms = Duration::from_millis;
        let mut queue = Queue::new(FIRST_READS);
        queue.piece = PART as usize;
        let mut answered = |running, took| {
            queue.running = running;
            queue.measured(Instant::now(), ms(took));
            queue.grow(Duration::ZERO);
            queue.size
        };
        // Nothing is known about the first one, however long it took.
        assert_eq!(answered(2, 1000), 3);
        assert_eq!(answered(2, 50), 3, "it isn't full, so this tells nothing");
        assert_eq!(answered(3, 199), 4);
        assert_eq!(answered(4, 200), 4, "long enough");
        assert_eq!(answered(4, 350), 4, "not too long yet");
        for _ in 0..MOST {
            answered(MOST, 50);
        }
        assert_eq!(answered(MOST, 50), MOST);
        let shorter = [0; 11].map(|_| answered(MOST, 351));
        assert_eq!(shorter, [18, 13, 9, 6, 4, 3, 2, 1, 1, 1, 1]);

        // Requests from before have met the longer queue.
        let sent = Instant::now();
        queue.size = 8;
        queue.shortened = Instant::now();
        queue.measured(sent.checked_sub(ms(1)).unwrap(), ms(5000));
        assert_eq!(queue.size, 8);
    }

    /// Everything else waits behind the piece that is on its way.
    #[test]
    fn slow_connections_get_small_pieces() {
        let line = Line::for_uploads();
        let _place = line.enter(|| false);
        let after = |queue| {
            line.measured(Instant::now(), Duration::from_millis(queue));
            line.succeeded(Duration::from_millis(1000));
            (line.piece() / 1024, line.size())
        };
        assert_eq!([1, 1, 1, 1, 1].map(after), [(32, 1), (64, 1), (128, 1), (256, 1), (256, 2)]);
        // First fewer parts, then smaller pieces.
        assert_eq!([1001, 1001, 1002, 1002].map(after), [(256, 1), (256, 1), (128, 1), (64, 1)]);
        assert_eq!([900, 501].map(after), [(64, 1), (64, 1)], "neither too long nor short");
        assert_eq!([500, 1002, 1002, 1002].map(after), [(128, 1), (64, 1), (32, 1), (16, 1)]);
        // The first measurement was faster than the queue could get long.
        line.measured(Instant::now(), Duration::from_millis(1));
        line.succeeded(Duration::from_millis(1001));
        assert_eq!(line.piece(), PIECE);
        line.succeeded(Duration::from_millis(1000));
        assert_eq!(line.piece(), 2 * PIECE);
    }

    #[test]
    fn large_transfers_take_turns_on_slow_connections() {
        let line = Line::for_reads();
        let first = line.take_turns();
        assert!(first.is_some());
        thread::scope(|scope| {
            let (entered, others) = channel();
            let line = &line;
            scope.spawn(move || entered.send(line.take_turns().is_some()).unwrap());
            assert!(others.recv_timeout(SOON).is_err());
            drop(first);
            assert!(others.recv_timeout(Duration::from_secs(10)).unwrap());
        });
        line.queue().piece *= 2;
        assert!(line.take_turns().is_none());
    }

    /// The first measurements come before the queue is long. At 10 KB/s, several
    /// parts would be on their way by then, and hold up everything for minutes.
    #[test]
    fn more_is_sent_only_after_something_has_arrived() {
        let line = Line::for_uploads();
        line.queue().piece = PART as usize;
        let short = Duration::from_millis(50);
        assert_eq!(line.size(), 1);
        let place = line.enter(|| false);
        line.succeeded(Duration::ZERO);
        assert_eq!(line.size(), 1, "nothing was measured yet");
        line.measured(Instant::now(), short);
        line.measured(Instant::now(), short);
        assert_eq!(line.size(), 1);
        line.succeeded(Duration::ZERO);
        assert_eq!(line.size(), 2);
        line.succeeded(Duration::ZERO);
        assert_eq!(line.size(), 2, "only one was on its way");
        let _second = line.enter(|| false);
        line.measured(Instant::now(), short * 20);
        line.succeeded(Duration::ZERO);
        assert_eq!(line.size(), 1);
        drop(place);
    }

    /// Otherwise a server that refuses everything would be asked without a break.
    #[test]
    fn rests_get_longer_while_everything_fails() {
        let line = Line::for_reads();
        let ms = |rest: Duration| rest.as_millis();
        // It met the shorter queue from before, but has to rest, too.
        let before = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
        line.queue().size = 5;
        assert_eq!((ms(line.failed(before)), line.size()), (100, 5));
        let sent = Instant::now();
        assert_eq!((ms(line.failed(sent)), line.size()), (100, 1));
        // Several that were under way at the same time.
        assert_eq!([(); 3].map(|()| ms(line.failed(sent))), [100; 3]);
        let rests = [(); 7].map(|()| ms(line.failed(Instant::now())));
        assert_eq!(rests, [200, 400, 800, 1600, 3200, 5000, 5000]);
        line.succeeded(Duration::ZERO);
        assert_eq!(ms(line.failed(Instant::now())), 100);
    }

    #[test]
    fn a_new_network_is_measured_again() {
        let line = Line::for_reads();
        line.queue().running = 3;
        line.queue().piece = PART as usize;
        line.measured(Instant::now(), Duration::from_millis(1));
        line.succeeded(Duration::ZERO);
        assert!(line.queue().size > FIRST_READS);
        line.failed(Instant::now());
        line.measure_again();
        assert_eq!(line.failed(Instant::now()), FIRST_REST);
        line.measure_again();
        assert_eq!((line.size(), line.piece()), (FIRST_READS, PIECE));
        line.measured(Instant::now(), Duration::from_millis(900));
        assert!(line.queue().size >= FIRST_READS, "a satellite isn't a queue");
        line.measure_again();
        line.measured(Instant::now(), Duration::from_millis(1400));
        assert!(line.queue().size < FIRST_READS, "even the first one was in the queue");
    }
}
