//> using scala 3.10.1
// A scope is closed before it ends, from the package it is in.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

def test(using s: Scope^, a: Async^): Unit = s.close()
