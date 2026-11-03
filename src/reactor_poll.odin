package odin_nb

import "core:fmt"
import "core:sys/posix"

init_poll_reactor :: proc() -> Reactor_Poll {
    return Reactor_Poll{}
}

destroy_poll_reactor :: proc(r: ^Reactor_Poll) {
    delete(r.poll_fds)
}

run_poll_reactor :: proc(r: ^Reactor, b: ^Reactor_Poll) {
    if len(r.handles) == 0 {
        fmt.eprintln("Exiting; no more handles to execute")
        return
    }

    for {
        for fd, handle in r.handles {
            p_fd := posix.pollfd{ fd = posix.FD(fd) }
            if .Read in handle.interests do p_fd.events += { .IN }
            if .Write in handle.interests do p_fd.events += { .OUT }
            append(&b.poll_fds, p_fd)
        }

        n_events := posix.poll(raw_data(b.poll_fds), u32(len(b.poll_fds)), -1)
        
        if n_events <= 0 do continue

        for p_fd in b.poll_fds {
            handle := r.handles[uintptr(p_fd.fd)]
            event := EventsBitSet {}

            if (p_fd.revents & { .HUP, .ERR, .NVAL }) != {} {
                // TODO: File descriptor has possibly closed ???
                // We need to somehow handle this.
                continue
            }

            if .IN in p_fd.revents do event += { .Readable }
            if .OUT in p_fd.revents do event += { .Writable }
    
            handle->callback(r, event)
        }

        clear(&b.poll_fds)
    }
}

Reactor_Poll :: struct {
    poll_fds: [dynamic]posix.pollfd
}
