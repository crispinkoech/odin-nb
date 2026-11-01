package odin_nb

import "core:fmt"
import "core:sys/kqueue"

init_kqueue_reactor :: proc() -> Reactor_KQueue {
    kqueue_reactor := Reactor_KQueue {
        // For some reason, kqueue fails to populate the eventlist when called with an empty
        // dynamic list
        eventlist = make([dynamic]kqueue.KEvent, 1),
    }
    return kqueue_reactor
}

destroy_kqueue_reactor:: proc(r: ^Reactor_KQueue) {
    delete(r.changelist)
    delete(r.eventlist)
    delete(r.handles)
}


run_kqueue_reactor :: proc(r: ^Reactor_KQueue) {
    kq, err := kqueue.kqueue()
    if err != nil {
        fmt.eprintfln("Encountered an error when setting up a queue: {}", err)
        return
    }

    if len(r.handles) == 0 {
        fmt.eprintfln("Exiting; no more handles to execute")
        return
    }

    for {
        n_events, err := kqueue.kevent(kq, r.changelist[:], r.eventlist[:], nil)
        #partial switch err {
        case nil:
            break
        case .ENOENT:
            // TODO: File descriptor isn't there anymore, maybe clean up?
            break
        case:
            fmt.eprintfln("Encountered error while polling for events: {}", err)
            return
        }

        clear(&r.changelist)
        if n_events > 0 {
            handle_kqueue_events(r)
        }
    }
}


handle_kqueue_events :: proc(r: ^Reactor_KQueue) {
    for e in r.eventlist {
        handle := r.handles[uintptr(e.ident)]

        if .Error in e.flags {
            if .Receipt not_in e.flags {
                fmt.eprintfln("Encountered kqueue error on fd {}: {} {}", e.ident, e.flags, e.filter)
            }
            continue
        }

        #partial switch e.filter {
        case .Read, .Write:
            event := EventsBitSet { .Readable if e.filter == .Read else .Writable }
            new_handle := handle->callback(event)
            // (Maybe) watch a new handle
            if new_handle != nil do update_kqueue_changelist(r, new_handle)
        case:
            fmt.eprintfln("Received unexpected event on fd {}: {}", e.ident, e.filter)
        }
    }
}

update_kqueue_changelist :: proc(r: ^Reactor_KQueue, handle: ^Handle) {
    r.handles[handle.fd] = handle
    append(&r.changelist, kqueue.KEvent {
        filter = .Read,
        ident = handle.fd,
        flags = { .Add, .Enable } if .Read in handle.interests else { .Delete, .Receipt },
    })

    append(&r.changelist, kqueue.KEvent {
        filter = .Write,
        ident = handle.fd,
        flags = { .Add, .Enable } if .Write in handle.interests else { .Delete, .Receipt },
    })
}

Reactor_KQueue :: struct {
    handles:    map[uintptr]^Handle,
    changelist: [dynamic]kqueue.KEvent,
    eventlist:  [dynamic]kqueue.KEvent,
}

