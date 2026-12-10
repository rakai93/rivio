/// Verifies that a File cannot be dropped while a read future borrows it.
use rivio::prelude::*;
use rivio::fs::File;

fn drop_file_while_read_pending(file: File) {
    let buf = Cursor::from(vec![0u8; 128]);
    let future = file.read(0, using_buf_mut(buf));
    drop(file); // ERROR: cannot move `file` because it is borrowed
    drop(future);
}

fn main() {}
