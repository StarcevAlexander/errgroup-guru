# errgroup-guru

**Go errgroup-style task groups for Rust** — run a batch of tasks on threads, wait for all of them and get the first error, with optional concurrency limits, zero dependencies.

For developers coming from Go's [golang.org/x/sync/errgroup](https://pkg.go.dev/golang.org/x/sync/errgroup) who miss `g.Go(task)` / `g.Wait()` for fan-out work, and for Rust developers who want one small obvious helper instead of hand-rolled join loops.

## Usage

```rust
use errgroup_guru::Group;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

let processed = Arc::new(AtomicUsize::new(0));
let mut group: Group<String> = Group::new();
for item in 0..8u32 {
    let processed = Arc::clone(&processed);
    group.go(move || {
        processed.fetch_add(item as usize, Ordering::Relaxed);
        Ok(())
    });
}
assert!(group.wait().is_ok());
assert_eq!(processed.load(Ordering::Relaxed), 28);
```

The first committed error is returned from `wait()`; all tasks always run to completion, exactly like Go's plain `errgroup.Group` without a context.

## Concurrency limit

`set_limit` mirrors Go's `SetLimit`: at most N tasks run at once, `go` blocks until a slot frees up, `try_go` returns `false` instead of blocking.

```rust
use errgroup_guru::Group;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

let active = Arc::new(AtomicUsize::new(0));
let mut group: Group<String> = Group::new();
group.set_limit(2);
for _ in 0..6 {
    let active = Arc::clone(&active);
    group.go(move || {
        active.fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(std::time::Duration::from_millis(10));
        active.fetch_sub(1, Ordering::Relaxed);
        Ok(())
    });
}
assert!(group.wait().is_ok());
```

## Scoped tasks

`scope` gives you a group whose tasks can borrow local variables — the same ergonomics as `std::thread::scope`, with error collection built in:

```rust
use errgroup_guru::scope;
use std::sync::Mutex;

let squares = Mutex::new(Vec::new());
let ((), result) = scope(|g| {
    for i in 0..4u64 {
        g.go(|| {
            squares.lock().unwrap().push(i * i);
            if i == 3 { Err(String::from("boom on 3")) } else { Ok(()) }
        });
    }
});
assert_eq!(result, Err(String::from("boom on 3")));
assert_eq!(*squares.lock().unwrap(), vec![0, 1, 4]);
```

## Semantics

- `wait` joins every task before returning the first committed error.
- A panicking task propagates its panic to the caller of `wait` (Go-style crash, not a swallowed error).
- `Group` requires `'static` tasks; `scope` accepts borrowed ones.

## License

Licensed under either of MIT or Apache-2.0, at your option.

Name is a tribute to Go's [x/sync/errgroup](https://pkg.go.dev/golang.org/x/sync/errgroup); this crate has no code shared with it and is an independent implementation for Rust.
