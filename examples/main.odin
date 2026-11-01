package odin_nb_example

import "core:fmt"
import "core:net"

import odin_nb "../src"

main :: proc() {
    reactor := odin_nb.init_reactor()
    defer odin_nb.destroy_reactor(&reactor)

    endpoint := net.Endpoint {
        address = net.IP4_Loopback,
        port = 8989,
    }

    _, server_err := odin_nb.listen_nb(&reactor, endpoint)
    if server_err {
        fmt.eprintfln("Failed to spawn server, exiting...")
        return
    }

    odin_nb.run_reactor(&reactor)
}
