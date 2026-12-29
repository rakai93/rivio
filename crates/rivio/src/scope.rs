use std::{
    marker::PhantomData,
    panic::{AssertUnwindSafe, resume_unwind},
    rc::Rc,
};

use futures_util::FutureExt;

use crate::{executor::TaskHandle, sync::Notify};

/// Opens an async closure which allows spawning scoped tasks.
///
/// This function calls the given async function with a [`Scope`] argument
/// which can be used to spawn non-`'static` tasks, meaning futures that
/// reference values from the surrounding scope.
///
/// This is safe inside the opened scoped because [`scope`] will await all
/// spawned tasks before exiting, ensuring the futures are completed and
/// dropped before the surrounding environment goes out of scope.
///
/// # Panics
///
/// Any panic from the given async function will be propagated.
/// Panicking is safe as all tasks are still awaited before returning.
///
/// # Example
///
/// ```
/// use std::cell::Cell;
/// use rivio::prelude::*;
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let mut n1 = 0;
///     let mut n2 = 0;
///     let mut n3 = 0;
///
///     let result = rivio::scope(async |s| {
///         // tasks spawned inside the scope can reference outer variables
///         let handle = s.spawn(async {
///             n1 = 1;
///             "foobar"
///         });
///
///         // detaching is save as the scope still awaits those tasks
///         s.spawn(async { n2 = 2; }).detach();
///
///         // canceling works as usual, dropping the handle does the same
///         s.spawn(async { n3 = 3; }).cancel();
///
///         // async operations can be awaited here as well
///         handle.await
///     }).await;
///
///     assert_eq!(n1, 1);
///     assert_eq!(n2, 2);
///     assert_eq!(n3, 0);
///     assert_eq!(result, "foobar");
///
///     Ok(())
/// }
/// ```
pub async fn scope<'env, F, T>(f: F) -> T
where
    F: for<'scope> AsyncFnOnce(&'scope Scope<'scope, 'env>) -> T,
{
    let scope = Scope::default();
    let result = AssertUnwindSafe(f(&scope)).catch_unwind().await;
    scope.await_tasks_done().await;
    result.map_err(resume_unwind).unwrap()
}

/// Passed to the async function by [`scope`], this struct allows spawning
/// non-`'static` tasks via [`Scope::spawn`].
#[derive(Default)]
pub struct Scope<'scope, 'env: 'scope> {
    notify: Rc<Notify>,
    /// Invariance over 'scope, to make sure 'scope cannot shrink,
    /// which is necessary for soundness.
    #[allow(clippy::struct_field_names)]
    scope: PhantomData<&'scope mut &'scope ()>,
    env: PhantomData<&'env mut &'env ()>,
}

impl<'scope> Scope<'scope, '_> {
    /// Spawns a scoped task which is allowed to reference data from its environment.
    ///
    /// This is safe because it is only usable within a [`scope`] async function.
    ///
    /// # Panics
    ///
    /// This function panics when called outside of an executor.
    pub fn spawn<F, T>(&'scope self, f: F) -> TaskHandle<'scope, T>
    where
        F: Future<Output = T> + 'scope,
        T: 'scope,
    {
        /// Helper that triggers [`Notify::notify_one`] on drop.
        // TODO: This could be a general purpose helper
        struct NotifyGuard(Rc<Notify>);

        impl Drop for NotifyGuard {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }

        let executor = crate::executor::Executor::current()
            .expect("`Scope::spawn` called outside of an executor");
        let notify_guard = NotifyGuard(self.notify.clone());

        let future = async move {
            // Move guard into future so notify is triggered in any case, e.g. on cancel or panic
            let _notify_guard = notify_guard;
            f.await
        };

        // SAFETY: lifetime constraints guarantee that referenced data outlives the future.
        // The wrapper future notifies the scope when it is done, allowing the scope
        // to await all spawned futures before releasing the scope
        unsafe { executor.spawn_scoped(future) }
    }

    async fn await_tasks_done(&self) {
        // Wait until our own refcount of `notify` is the last one, meaning
        // all tasks have finished.
        while Rc::strong_count(&self.notify) > 1 {
            self.notify.notified().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::Executor;

    #[test_log::test]
    fn test_scope_spawn_non_static() {
        let executor = Executor::new().unwrap();
        let mut counter = 0;
        let result = executor
            .block_on(async {
                scope(async |s| {
                    let handle = s.spawn(async {
                        counter += 1;
                        counter
                    });
                    handle.await
                })
                .await
            })
            .unwrap();

        assert_eq!(result, 1);
        assert_eq!(counter, 1);
    }

    #[test_log::test]
    fn test_scope_detach() {
        let executor = Executor::new().unwrap();
        let mut called = false;
        executor
            .block_on(async {
                scope(async |s| {
                    s.spawn(async {
                        crate::yield_now().await;
                        called = true;
                    })
                    .detach();
                })
                .await;
            })
            .unwrap();

        assert!(called);
    }

    #[test_log::test]
    fn test_scope_cancel() {
        let executor = Executor::new().unwrap();
        let mut called = false;
        executor
            .block_on(async {
                scope(async |s| {
                    let handle = s.spawn(async {
                        called = true;
                    });
                    handle.cancel();
                })
                .await;
            })
            .unwrap();

        assert!(!called);
    }

    #[test_log::test]
    #[should_panic(expected = "spawning panic")]
    fn test_scope_panic_propagation() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                scope(async |s| {
                    let handle = s.spawn(async {
                        panic!("spawning panic");
                    });
                    handle.await;
                })
                .await;
            })
            .unwrap();
    }
}
