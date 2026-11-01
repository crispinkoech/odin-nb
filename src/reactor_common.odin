package odin_nb

init_reactor :: proc() -> Reactor {
    when (
        ODIN_OS == .Darwin ||
        ODIN_OS == .FreeBSD ||
        ODIN_OS == .OpenBSD
    ) {
       return init_kqueue_reactor() 
    }
}


destroy_reactor :: proc(reactor: ^Reactor) {
    #partial switch &r in reactor {
    case Reactor_KQueue:
        destroy_kqueue_reactor(&r)
    }
}


run_reactor :: proc(reactor: ^Reactor) {
    #partial switch &r in reactor {
    case Reactor_KQueue:
        run_kqueue_reactor(&r)
    }
}

handle_events :: proc(reactor: ^Reactor) {
    #partial switch &r in reactor  {
    case Reactor_KQueue:
        handle_kqueue_events(&r)
    }
}


update_changelist :: proc(reactor: ^Reactor, h: ^Handle) {
    #partial switch &r in reactor {
    case Reactor_KQueue:
        update_kqueue_changelist(&r, h)
    }
}

Reactor :: union {
    Reactor_KQueue,
}

Handle :: struct {
    fd:        uintptr,
    callback:  proc(_: rawptr, _: EventsBitSet) -> ^Handle,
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
