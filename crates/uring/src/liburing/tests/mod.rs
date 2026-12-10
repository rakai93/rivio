//! This module is named "tests" so that llvm-cov excludes it from coverage.
//! As long as attributes to disable coverage are unstable, this is our workaround.

#[cfg(not(test))]
pub(super) use ::rivio_liburing_sys;

#[cfg(test)]
#[mockall::automock]
#[allow(
    unused_variables,
    clippy::missing_safety_doc,
    dead_code,  // rustc does not understand our mocking / doubling stuff
)]
pub(super) mod rivio_liburing_sys {
    pub use ::rivio_liburing_sys::*;

    // Probe

    pub unsafe fn io_uring_get_probe_ring(ring: *mut io_uring) -> *mut io_uring_probe {
        unreachable!()
    }
    pub unsafe fn io_uring_get_probe() -> *mut io_uring_probe {
        unreachable!()
    }
    pub unsafe fn io_uring_free_probe(probe: *mut io_uring_probe) {
        unreachable!()
    }
    pub unsafe fn io_uring_opcode_supported(
        p: *const io_uring_probe,
        op: ::std::os::raw::c_int,
    ) -> ::std::os::raw::c_int {
        unreachable!()
    }

    // Uring

    pub unsafe fn io_uring_queue_init_params(
        entries: ::std::os::raw::c_uint,
        ring: *mut io_uring,
        p: *mut io_uring_params,
    ) -> ::std::os::raw::c_int {
        unreachable!()
    }

    pub unsafe fn io_uring_register_buffers(
        ring: *mut io_uring,
        iovecs: *const iovec,
        nr_iovecs: ::std::os::raw::c_uint,
    ) -> ::std::os::raw::c_int {
        unreachable!()
    }

    pub unsafe fn io_uring_unregister_buffers(ring: *mut io_uring) -> ::std::os::raw::c_int {
        unreachable!()
    }

    pub unsafe fn io_uring_get_sqe(ring: *mut io_uring) -> *mut io_uring_sqe {
        unreachable!()
    }

    pub unsafe fn io_uring_sq_space_left(ring: *const io_uring) -> ::std::os::raw::c_uint {
        unreachable!()
    }

    pub unsafe fn io_uring_submit_and_get_events(ring: *mut io_uring) -> ::std::os::raw::c_int {
        unreachable!()
    }

    pub unsafe fn io_uring_submit(ring: *mut io_uring) -> ::std::os::raw::c_int {
        unreachable!()
    }

    pub unsafe fn io_uring_wait_cqe(
        ring: *mut io_uring,
        cqe_ptr: *mut *mut io_uring_cqe,
    ) -> ::std::os::raw::c_int {
        unreachable!()
    }

    pub unsafe fn io_uring_cqe_seen(ring: *mut io_uring, cqe: *mut io_uring_cqe) {
        unreachable!()
    }

    pub unsafe fn io_uring_peek_batch_cqe(
        ring: *mut io_uring,
        cqes: *mut *mut io_uring_cqe,
        count: ::std::os::raw::c_uint,
    ) -> ::std::os::raw::c_uint {
        unreachable!()
    }

    pub unsafe fn io_uring_cq_advance(ring: *mut io_uring, nr: ::std::os::raw::c_uint) {
        unreachable!()
    }

    pub unsafe fn io_uring_register_files(
        ring: *mut io_uring,
        files: *const ::std::os::raw::c_int,
        nr_files: ::std::os::raw::c_uint,
    ) -> ::std::os::raw::c_int {
        unreachable!()
    }

    pub unsafe fn io_uring_register_files_update(
        ring: *mut io_uring,
        off: ::std::os::raw::c_uint,
        files: *const ::std::os::raw::c_int,
        nr_files: ::std::os::raw::c_uint,
    ) -> ::std::os::raw::c_int {
        unreachable!()
    }

    pub unsafe fn io_uring_queue_exit(ring: *mut io_uring) {
        unreachable!()
    }

    pub unsafe fn io_uring_enter(
        fd: ::std::os::raw::c_uint,
        to_submit: ::std::os::raw::c_uint,
        min_complete: ::std::os::raw::c_uint,
        flags: ::std::os::raw::c_uint,
        sig: *mut sigset_t,
    ) -> ::std::os::raw::c_int {
        unreachable!()
    }

    // SQE prep

    pub unsafe fn io_uring_prep_multishot_accept(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        addr: *mut sockaddr,
        addrlen: *mut socklen_t,
        flags: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_accept(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        addr: *mut sockaddr,
        addrlen: *mut socklen_t,
        flags: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_bind(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        addr: *mut sockaddr,
        addrlen: socklen_t,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_cancel(
        sqe: *mut io_uring_sqe,
        user_data: *mut ::std::os::raw::c_void,
        flags: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_close(sqe: *mut io_uring_sqe, fd: ::std::os::raw::c_int) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_connect(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        addr: *const sockaddr,
        addrlen: socklen_t,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_fallocate(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        mode: ::std::os::raw::c_int,
        offset: __u64,
        len: __u64,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_fsync(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        fsync_flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_ftruncate(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        len: loff_t,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_listen(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        backlog: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_nop(sqe: *mut io_uring_sqe) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_open(
        sqe: *mut io_uring_sqe,
        path: *const ::std::os::raw::c_char,
        flags: ::std::os::raw::c_int,
        mode: mode_t,
    ) {
        unreachable!()
    }

    #[allow(clippy::similar_names)]
    pub unsafe fn io_uring_prep_provide_buffers(
        sqe: *mut io_uring_sqe,
        addr: *mut ::std::os::raw::c_void,
        len: ::std::os::raw::c_int,
        nr: ::std::os::raw::c_int,
        bgid: ::std::os::raw::c_int,
        bid: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_read(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        buf: *mut ::std::os::raw::c_void,
        nbytes: ::std::os::raw::c_uint,
        offset: __u64,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_read_fixed(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        buf: *mut ::std::os::raw::c_void,
        nbytes: ::std::os::raw::c_uint,
        offset: __u64,
        buf_index: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_read_multishot(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        nbytes: ::std::os::raw::c_uint,
        offset: __u64,
        buf_group: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_recv(
        sqe: *mut io_uring_sqe,
        sockfd: ::std::os::raw::c_int,
        buf: *mut ::std::os::raw::c_void,
        len: usize,
        flags: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_recv_multishot(
        sqe: *mut io_uring_sqe,
        sockfd: ::std::os::raw::c_int,
        buf: *mut ::std::os::raw::c_void,
        len: usize,
        flags: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_recvmsg(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        msg: *mut msghdr,
        flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_recvmsg_multishot(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        msg: *mut msghdr,
        flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_sendmsg(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        msg: *mut msghdr,
        flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_send(
        sqe: *mut io_uring_sqe,
        sockfd: ::std::os::raw::c_int,
        buf: *const ::std::os::raw::c_void,
        len: usize,
        flags: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_send_zc(
        sqe: *mut io_uring_sqe,
        sockfd: ::std::os::raw::c_int,
        buf: *const ::std::os::raw::c_void,
        len: usize,
        flags: ::std::os::raw::c_int,
        zc_flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_sendmsg_zc(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        msg: *mut msghdr,
        flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_cmd_sock(
        sqe: *mut io_uring_sqe,
        cmd_op: ::std::os::raw::c_int,
        fd: ::std::os::raw::c_int,
        level: ::std::os::raw::c_int,
        optname: ::std::os::raw::c_int,
        optval: *mut ::std::os::raw::c_void,
        optlen: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_cmd_getsockname(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        sockaddr: *mut sockaddr,
        sockaddr_len: *mut socklen_t,
        peer: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_socket(
        sqe: *mut io_uring_sqe,
        domain: ::std::os::raw::c_int,
        type_: ::std::os::raw::c_int,
        protocol: ::std::os::raw::c_int,
        flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_statx(
        sqe: *mut io_uring_sqe,
        dfd: ::std::os::raw::c_int,
        path: *const ::std::os::raw::c_char,
        flags: ::std::os::raw::c_int,
        mask: ::std::os::raw::c_uint,
        statxbuf: *mut statx,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_timeout(
        sqe: *mut io_uring_sqe,
        ts: *mut __kernel_timespec,
        count: ::std::os::raw::c_uint,
        flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_link_timeout(
        sqe: *mut io_uring_sqe,
        ts: *mut __kernel_timespec,
        flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_timeout_update(
        sqe: *mut io_uring_sqe,
        ts: *const __kernel_timespec,
        user_data: __u64,
        flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_write(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        buf: *const ::std::os::raw::c_void,
        nbytes: ::std::os::raw::c_uint,
        offset: __u64,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_madvise(
        sqe: *mut io_uring_sqe,
        addr: *mut ::std::os::raw::c_void,
        length: __u32,
        advice: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_write_fixed(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        buf: *const ::std::os::raw::c_void,
        nbytes: ::std::os::raw::c_uint,
        offset: __u64,
        buf_index: ::std::os::raw::c_int,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_readv(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        iovecs: *const iovec,
        nr_vecs: ::std::os::raw::c_uint,
        offset: __u64,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_writev(
        sqe: *mut io_uring_sqe,
        fd: ::std::os::raw::c_int,
        iovecs: *const iovec,
        nr_vecs: ::std::os::raw::c_uint,
        offset: __u64,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_splice(
        sqe: *mut io_uring_sqe,
        fd_in: ::std::os::raw::c_int,
        off_in: i64,
        fd_out: ::std::os::raw::c_int,
        off_out: i64,
        nbytes: ::std::os::raw::c_uint,
        splice_flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }

    pub unsafe fn io_uring_prep_tee(
        sqe: *mut io_uring_sqe,
        fd_in: ::std::os::raw::c_int,
        fd_out: ::std::os::raw::c_int,
        nbytes: ::std::os::raw::c_uint,
        splice_flags: ::std::os::raw::c_uint,
    ) {
        unreachable!()
    }
}
