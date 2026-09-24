package odin_nb

import "core:fmt"
import "core:sys/kqueue"

init_reactor :: proc(r: ^Reactor) {
    // For some reason, kqueue fails to populate the eventlist when called with an empty
    // dynamic list
    r.eventlist = make([dynamic]kqueue.KEvent, 1)
}

destroy_reactor :: proc(r: ^Reactor) {
    delete(r.changelist)
    delete(r.eventlist)
    delete(r.handles)
}

run_reactor :: proc(r: ^Reactor) {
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
        if err != nil {
            fmt.eprintfln("Encountered error while polling for events: {}", err)
            return
        }

        clear(&r.changelist)
        if n_events > 0 {
            handle_events(r)
        }
    }
}

update_changelist :: proc(r: ^Reactor, handle: Handle) {
    append(&r.changelist, kqueue.KEvent{
        filter = .Read,
        ident = handle.fd,
        flags = { .Add, .Enable } if .Read in handle.interests else { .Delete, .Receipt },
    })

    append(&r.changelist, kqueue.KEvent{
        filter = .Write,
        ident = handle.fd,
        flags = { .Add, .Enable } if .Write in handle.interests else { .Delete, .Receipt },
    })
}

handle_events :: proc(r: ^Reactor) {
    for e in r.eventlist {
        handle := r.handles[uintptr(e.ident)]
        callback := handle.callback

        if .Error in e.flags {
            if .Receipt not_in e.flags {
                fmt.eprintfln("Encountered kqueue error on fd {}: {} {}", e.ident, e.flags, e.filter)
            }
            continue
        }

        #partial switch e.filter {
        case .Read: callback(r, handle, EventsBitSet { .Readable })
        case .Write: callback(r, handle, EventsBitSet { .Writable })
        case: fmt.eprintfln("Received unexpected event on fd {}: {}", e.ident, e.filter)
        }
    }
}

Reactor :: struct {
    handles:    map[uintptr]^Handle,
    changelist: [dynamic]kqueue.KEvent,
    eventlist:  [dynamic]kqueue.KEvent,
}

Handle :: struct {
    fd:         uintptr,
    callback:   proc(_: ^Reactor, h: rawptr, _: EventsBitSet),
    interests:  InterestsBitSet,
}

InterestsBitSet :: bit_set[Interest]
Interest :: enum {
    Read,
    Write,
}

EventsBitSet :: bit_set[Event]
Event :: enum {
    Readable,
    Writable,
}
