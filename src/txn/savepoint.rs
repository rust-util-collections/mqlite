//! Transaction-local savepoint frames. M2 supplies before-images and rollback.

#[derive(Debug, Default)]
pub(super) struct Savepoints {
    _private: (),
}
