(in-package #:cl-libp2p)

(defvar *protocol-names* (make-hash-table :test 'eq))
(defvar *protocol-lock* (bt2:make-lock))

(defmacro define-protocol (name protocol (stream peer) &body body)
  "Define a handler for one incoming stream and its authenticated peer."
  `(progn
     (defun ,name (,stream ,peer) ,@body)
     (bt2:with-lock-held (*protocol-lock*)
       (setf (gethash #',name *protocol-names*) ,protocol))
     ',name))

(defun deliver-stream (stream handler executor on-error)
  ;; The executor takes ownership on normal return. A rejected submission
  ;; must release the stream even when the error callback exits nonlocally.
  (let ((submitted nil))
    (unwind-protect
         (handler-case
             (progn
               (funcall executor
                        (lambda ()
                          (cl:with-open-stream (input stream)
                            (handler-case
                                (funcall handler input (make-peer (stream-peer input)))
                              (closed () nil)
                              (error (c) (funcall on-error c))))))
               (setf submitted t))
           (error (c) (funcall on-error c)))
      (unless submitted (close stream)))))

(defun serve-protocol (node name handler executor on-error)
  ;; One serial acceptor per installed handler, never the node dispatcher.
  (unwind-protect
       (loop
         (handler-case
             (let ((stream (accept-stream node name :timeout nil)))
               (deliver-stream stream handler executor on-error))
           (closed () (return))
           (busy () (sleep 0.05))
           (error (c) (funcall on-error c) (return))))
    (bt2:with-lock-held ((node-lock node))
      (remhash name (handlers node)))))

(defun register-protocol (node protocol &key handler (executor #'funcall)
                                          (on-error (lambda (c) (warn "Protocol error: ~A" c))))
  "Register a name for manual accepts or install a handler until node close.
EXECUTOR accepts a zero-argument thunk and must run it once or signal rejection."
  (when (functionp protocol)
    (setf handler protocol
          protocol (or (bt2:with-lock-held (*protocol-lock*)
                         (gethash handler *protocol-names*))
                       (error "Use DEFINE-PROTOCOL or supply a name and :HANDLER."))))
  (check-type protocol string)
  (check-type executor function)
  (check-type on-error function)
  (check-type handler (or null function))
  (let ((name (copy-seq (register-name node protocol))))
    (when handler
      (check-result
       (bt2:with-lock-held ((node-lock node))
         (cond ((failure node))
               ((gethash name (handlers node)) -5)
               (t (setf (gethash name (handlers node))
                        (bt2:make-thread
                         (lambda () (serve-protocol node name handler executor on-error))
                         :name (format nil "libp2p ~A" name))))))
       :register-protocol))
    protocol))
