/// Verifies that a File cannot be closed while a write future borrows it.
use rivio::prelude::*;
use rivio::fs::File;

fn close_file_while_write_pending(file: File) {
    let buf = Cursor::new(vec![1u8; 64]);
    let future = file.write(0, using_buf(buf));
    file.close(); // ERROR: cannot move `file` because it is borrowed
    drop(future);
}

fn main() {}
