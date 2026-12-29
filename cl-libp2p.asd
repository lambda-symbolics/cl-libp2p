(asdf:defsystem "cl-libp2p"
  :description "Authenticated libp2p streams, requests and peer events"
  :depends-on ("cffi" "trivial-gray-streams" (:version "bordeaux-threads" "0.9.4"))
  :serial t
  :components ((:file "src/ffi") (:file "src/core") (:file "src/streams")
               (:file "src/peers") (:file "src/identity") (:file "src/peerstore")
               (:file "src/api") (:file "src/services") (:file "src/protocols"))
  :in-order-to ((test-op (test-op "cl-libp2p/tests"))))

(asdf:defsystem "cl-libp2p/tests"
  :depends-on ("cl-libp2p")
  :serial t
  :components ((:file "tests/api") (:file "tests/handlers") (:file "tests/identity")
               (:file "tests/peerstore") (:file "tests/services"))
  :perform (test-op (op system) (uiop:symbol-call :cl-libp2p.tests :run)))

(asdf:defsystem "cl-libp2p/jobpond"
  :depends-on ("cl-libp2p" "cl-jobpond/mailboxes")
  :components ((:file "src/jobpond"))
  :in-order-to ((test-op (test-op "cl-libp2p/jobpond-tests"))))

(asdf:defsystem "cl-libp2p/jobpond-tests"
  :depends-on ("cl-libp2p/jobpond")
  :components ((:file "tests/jobpond"))
  :perform (test-op (op system) (uiop:symbol-call :cl-libp2p.jobpond-tests :run)))
