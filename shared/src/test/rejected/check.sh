#!/bin/sh
# What capture checked code may not do with what is lent to it: each file here is to be rejected by the capture
# checker (or, something opened with no scope, by the type checker), but those named `accepted*`, the same settings used as they may be, which are to compile, and those named
# `uncaught*`: what leaks and compiles all the same, kept so that it is known when one of them no longer does.
#
# Run from the repository's root, after `sbt rootJVM/compile`. Needs `scala-cli`. Where there is a TLS module, its
# cases (`tls/shared/src/test/rejected`) are checked too, after `sbt tlsJVM/compile`, and likewise an HTTP module's
# (`http/shared/src/test/rejected`), after `sbt httpJVM/compile`.
classes=target/out/jvm/scala-3.10.1/gears/classes
here=$(dirname "$0")
[ -d "$classes" ] || { echo "no classes at $classes: run sbt rootJVM/compile first"; exit 2; }
files="$here/*.scala"
tls=tls/shared/src/test/rejected
if [ -d "$tls" ]; then
  tlsClasses=target/out/jvm/scala-3.10.1/gears-tls/classes
  [ -d "$tlsClasses" ] || { echo "no classes at $tlsClasses: run sbt tlsJVM/compile first"; exit 2; }
  classes="$classes:$tlsClasses"
  files="$files $tls/*.scala"
fi
http=http/shared/src/test/rejected
if [ -d "$http" ]; then
  httpClasses=target/out/jvm/scala-3.10.1/gears-http/classes
  [ -d "$httpClasses" ] || { echo "no classes at $httpClasses: run sbt httpJVM/compile first"; exit 2; }
  classes="$classes:$httpClasses"
  files="$files $http/*.scala"
fi
root=$(pwd)
classpath=$(echo "$classes" | sed "s|^|$root/|; s|:|:$root/|g")
esc=$(printf '\033')
failed=0
for file in $files; do
  name=$(basename "$file" .scala)
  work=$(mktemp -d)
  cp "$file" "$work/case.scala"
  out=$(cd "$work" && scala-cli compile . --server=false --classpath "$classpath" 2>&1)
  status=$?
  out=$(echo "$out" | sed "s/$esc\[[0-9;]*m//g") # what it says is coloured in the middle of a type
  rm -rf "$work"
  if [ "${name#accepted}" != "$name" ]; then
    if [ $status -eq 0 ]; then echo "ok        $name compiles"; else echo "WRONG     $name does not compile"; echo "$out"; failed=1; fi
  elif [ "${name#uncaught}" != "$name" ]; then
    if [ $status -eq 0 ]; then echo "NOT CAUGHT $name compiles, as it did"; else echo "NEWS      $name is now rejected: it is no longer one of these"; fi
  elif [ $status -ne 0 ] && echo "$out" | grep -q "outlives its scope\|cannot flow into capture set\|is not included in the allowed capture set\|does not conform to lower bound scala.caps.CapSet^{\|does not conform to upper bound scala.caps.CapSet^{any.only\[SharedCapability\]}\|No given instance of type \(gears.async.streams.\(Scope\|Scope.Opening\)\|[A-Za-z.]*[.]Ending\)\|cannot be accessed as a member of \((s : gears.async.streams.Scope^)\|(o : gears.async.streams.Scope.Opening^)\|gears.async.streams.Scope.Opening\|[A-Za-z.]*[.]Ending\)\|Required: [A-Za-z.]*[.]Ending"; then
    echo "ok        $name is rejected"
  else
    echo "WRONG     $name is not rejected as it is to be"; echo "$out" | tail -5; failed=1
  fi
done
exit $failed
