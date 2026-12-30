//> using scala 3.10.1
// What a resource is made with is ended by a user, from the package it is in.
package gears.async.streams

import language.experimental.captureChecking

import gears.async.*

def test(using o: Resource.Opening^): Unit = o.end(): Unit
