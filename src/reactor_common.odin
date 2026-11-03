package odin_nb

init_reactor :: proc() -> Reactor {
    r := Reactor {}
    when (
        ODIN_OS == .Darwin ||
        ODIN_OS == .FreeBSD ||
        ODIN_OS == .NetBSD ||
        ODIN_OS == .OpenBSD
    ) {
        r.backend = init_kqueue_reactor() 
    } else {
        // TODO: When would we want to default to posix poll?
        r.backend = init_poll_reactor()
    }
    return r
}

destroy_reactor :: proc(r: ^Reactor) {
    delete(r.handles)
    #partial switch &b in r.backend {
    case Reactor_KQueue:
        destroy_kqueue_reactor(&b)
    case Reactor_Poll:
        destroy_poll_reactor(&b)
    }
}

run_reactor :: proc(r: ^Reactor) {
    #partial switch &b in r.backend {
    case Reactor_KQueue:
        run_kqueue_reactor(r, &b)
    case Reactor_Poll:
        run_poll_reactor(r, &b)
    }
}

update_changelist :: proc(r: ^Reactor, h: ^Handle) {
    r.handles[h.fd] = h
    #partial switch &b in r.backend {
    case Reactor_KQueue:
        update_kqueue_changelist(r, &b, h)
    }
}

Reactor :: struct{
    handles: map[uintptr]^Handle,
    backend: union {
        Reactor_KQueue,
        Reactor_Poll,
    }
}

Handle :: struct {
    fd:        uintptr,
    callback:  proc(_: ^Handle, _: ^Reactor, _: EventsBitSet),
    interests: InterestsBitSet,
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
