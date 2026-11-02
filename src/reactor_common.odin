package odin_nb

init_reactor :: proc() -> Reactor {
    when (
        ODIN_OS == .Darwin ||
        ODIN_OS == .FreeBSD ||
        ODIN_OS == .NetBSD ||
        ODIN_OS == .OpenBSD
    ) {
        return init_kqueue_reactor() 
    } else {
        // TODO: When would we want to default to posix poll?
        return init_poll_reactor()
    }
}

destroy_reactor :: proc(reactor: ^Reactor) {
    #partial switch &r in reactor {
    case Reactor_KQueue:
        destroy_kqueue_reactor(&r)
    case Reactor_Poll:
        destroy_poll_reactor(&r)
    }
}

run_reactor :: proc(reactor: ^Reactor) {
    #partial switch &r in reactor {
    case Reactor_KQueue:
        run_kqueue_reactor(&r)
    case Reactor_Poll:
        run_poll_reactor(&r)
    }
}

update_changelist :: proc(reactor: ^Reactor, h: ^Handle) {
    #partial switch &r in reactor {
    case Reactor_KQueue:
        update_kqueue_changelist(&r, h)
    case Reactor_Poll:
        update_poll_handles(&r, h)
    }
}

Reactor :: union {
    Reactor_KQueue,
    Reactor_Poll,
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
