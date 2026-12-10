/// Verifies that a File cannot be closed while a read future borrows it.
///
/// The `read` method returns a `ReadFuture<'_, K>` which borrows `&self`.
/// Calling `close(self)` moves the file, which conflicts with the outstanding borrow.
use rivio::prelude::*;
use rivio::fs::File;

fn close_file_while_read_pending(file: File) {
    let buf = Cursor::from(vec![0u8; 128]);
    let future = file.read(0, using_buf_mut(buf));
    file.close(); // ERROR: cannot move `file` because it is borrowed
    drop(future);
}

fn main() {}
