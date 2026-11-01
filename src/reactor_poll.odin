package odin_nb

import "core:fmt"
import "core:sys/posix"

init_poll_reactor :: proc() -> Reactor_Poll {
    return Reactor_Poll{}
}

destroy_poll_reactor :: proc(r: ^Reactor_Poll) {
    delete(r.handles)
}

run_poll_reactor :: proc(r: ^Reactor_Poll) {
    if len(r.handles) == 0 {
        fmt.eprintln("Exiting; no more handles to execute")
        return
    }

    pollfds: [dynamic]posix.pollfd
    defer delete(pollfds)

    for {
        for fd, handle in r.handles {
            pfd := posix.pollfd{ fd = fd }
            if .Read in handle.interests do pfd.events += { .IN }
            if .Write in handle.interests do pfd.events += { .OUT }
            append(&pollfds, pfd)
        }

        n_events := posix.poll(raw_data(pollfds), u32(len(pollfds)), -1)
        
        if n_events <= 0 do continue

        for pfd in pollfds {
            handle := r.handles[pfd.fd]
            event := EventsBitSet {}

            if (pfd.revents & { .HUP, .ERR, .NVAL }) != {} {
                // TODO: File descriptor has possibly closed ???
                // We need to somehow handle this.
                continue
            }

            if .IN in pfd.revents do event += { .Readable }
            if .OUT in pfd.revents do event += { .Writable }
    
            new_handle := handle->callback(event)
            // (Maybe) watch a new handle
            if new_handle != nil do update_poll_handles(r, new_handle)
        }

        clear(&pollfds)
    }
}

update_poll_handles :: proc(r: ^Reactor_Poll, handle: ^Handle) {
    r.handles[posix.FD(handle.fd)] = handle
}

Reactor_Poll :: struct {
    handles: map[posix.FD]^Handle,
}