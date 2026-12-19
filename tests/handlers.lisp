(in-package #:cl-libp2p.tests)

(defun check-accept-recovery ()
  (p2p:with-node (server :listen "/ip4/127.0.0.1/tcp/0")
    (let ((registered (bt2:make-semaphore)) (reported (bt2:make-semaphore))
          (handled (bt2:make-semaphore)) (first t))
      ;; Start before native registration so the first submit fails. Repair
      ;; it from the reporter, then fail once more after inline execution.
      (p2p::start-acceptor
       server "/recover"
       (lambda (stream peer)
         (declare (ignore stream peer))
         (bt2:signal-semaphore handled))
       (lambda (thunk)
         (funcall thunk)
         (when first (setf first nil) (error "After inline execution")))
       (lambda (condition)
         (etypecase condition
           (p2p:p2p-error
            (p2p:register-protocol server "/recover")
            (bt2:signal-semaphore registered))
           (simple-error (bt2:signal-semaphore reported)))))
      (assert (bt2:wait-on-semaphore registered :timeout 3))
      (p2p:with-node (client)
        (dotimes (i 2)
          (p2p:with-open-stream (out client (p2p:node-address server) "/recover")
            (assert (bt2:wait-on-semaphore handled :timeout 3))
            (when (zerop i) (assert (bt2:wait-on-semaphore reported :timeout 3)))))))))

(defun check-worker-ownership ()
  (p2p:with-node (server :listen "/ip4/127.0.0.1/tcp/0")
    (p2p:register-protocol server "/worker")
    (p2p:with-node (client)
      (p2p:with-open-stream (out client (p2p:node-address server) "/worker")
        (let ((input (p2p:accept-stream server "/worker" :timeout 3))
              (started (bt2:make-semaphore)) (finish (bt2:make-semaphore))
              (worker nil) (reports 0))
          (unwind-protect
               (progn
                 (p2p::deliver-stream
                  input
                  (lambda (stream peer)
                    (declare (ignore stream peer))
                    (bt2:signal-semaphore started)
                    (bt2:wait-on-semaphore finish :timeout 3))
                  (lambda (thunk)
                    (setf worker (bt2:make-thread thunk))
                    (assert (bt2:wait-on-semaphore started :timeout 3))
                    (error "After worker started"))
                  (lambda (c) (declare (ignore c)) (incf reports)))
                 (assert (= reports 1))
                 (assert (open-stream-p input)))
            (bt2:signal-semaphore finish)
            (when worker (bt2:join-thread worker)))
          (assert (not (open-stream-p input))))))))

(defun check-concurrent-handler-close ()
  (p2p:with-node (server :listen "/ip4/127.0.0.1/tcp/0")
    (let ((started (bt2:make-semaphore)) (proceed (bt2:make-semaphore))
          (finished (bt2:make-semaphore)))
      (dolist (name '("/left" "/right"))
        (p2p:register-protocol
         server name :handler
         (lambda (stream peer)
           (declare (ignore stream peer))
           (bt2:signal-semaphore started)
           (when (bt2:wait-on-semaphore proceed :timeout 5)
             (p2p:close-node server)
             (bt2:signal-semaphore finished)))))
      (p2p:with-node (client)
        (p2p:with-open-stream (left client (p2p:node-address server) "/left")
          (p2p:with-open-stream (right client (p2p:node-address server) "/right")
            (loop repeat 2 do (assert (bt2:wait-on-semaphore started :timeout 3)))
            (bt2:signal-semaphore proceed :count 2)
            (loop repeat 2 do (assert (bt2:wait-on-semaphore finished :timeout 3))))))
      (p2p:close-node server)
      (assert (not (bt2:thread-alive-p (p2p::dispatcher server))))
      (loop for thread being the hash-values of (p2p::handlers server)
            do (assert (not (bt2:thread-alive-p thread)))))))

(defun check-handlers ()
  (check-accept-recovery)
  (check-worker-ownership)
  (check-concurrent-handler-close))