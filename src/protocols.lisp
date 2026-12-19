(in-package #:cl-libp2p)

(defvar *protocol-definitions* (make-hash-table :test 'eq))
(defvar *protocol-lock* (bt2:make-lock))

(defmacro define-protocol (name protocol (stream peer) &body body)
  "Define a handler for one incoming stream and its authenticated peer."
  `(progn
     (defun ,name (,stream ,peer) ,@body)
     (let ((wire-name ,protocol))
       (check-type wire-name string)
       (bt2:with-lock-held (*protocol-lock*)
         (setf (gethash ',name *protocol-definitions*) (copy-seq wire-name))))
     ',name))

(defun protocol-name (handler)
  ;; Keep only the defining symbol and its current wire name. Never retain
  ;; old function objects when reloading a protocol in a live image.
  (bt2:with-lock-held (*protocol-lock*)
    (loop for symbol being the hash-keys of *protocol-definitions* using (hash-value name)
          when (and (fboundp symbol) (eq handler (symbol-function symbol)))
            return (copy-seq name))))

(defun report-protocol-error (on-error condition)
  ;; A broken reporter must not turn a handler failure into an executor
  ;; rejection or stop the acceptor. Report it through the warning system.
  (handler-case (funcall on-error condition)
    (error (cause) (warn "Protocol error reporter failed: ~A (reporting ~A)" cause condition))))

(defun run-handler (stream handler on-error)
  (handler-case
      (cl:with-open-stream (input stream)
        (funcall handler input (make-peer (stream-peer input))))
    (closed () nil)
    (error (c) (report-protocol-error on-error c))))

(defun deliver-stream (stream handler executor on-error)
  ;; An executor either accepts the thunk or signals before running it.
  ;; Run cleanup before reporting a rejection, even on a nonlocal exit.
  (let ((submitted nil) (entered nil))
    (handler-case
        (unwind-protect
             (progn
               (funcall executor (lambda ()
                                   (setf entered t)
                                   (run-handler stream handler on-error)))
               (setf submitted t))
          (unless (or submitted entered) (close stream)))
      (error (c)
        ;; An error escaping inline execution isn't an admission failure.
        (if entered (error c) (report-protocol-error on-error c))))))

(defun serve-protocol (node name handler executor on-error)
  ;; One serial acceptor per installed handler, never the node dispatcher.
  (unwind-protect
       (loop
         (let ((stream (handler-case (accept-stream node name :timeout nil)
                         (closed () (return))
                         (busy () (sleep 0.05))
                         (error (c) (report-protocol-error on-error c) (return)))))
           (when stream (deliver-stream stream handler executor on-error))))
    (bt2:with-lock-held ((node-lock node))
      (remhash name (handlers node)))))

(defun register-protocol (node protocol &key handler (executor #'funcall)
                                          (on-error (lambda (c) (warn "Protocol error: ~A" c))))
  "Register a name for manual accepts or install a handler until node close.
EXECUTOR accepts a zero-argument thunk and must run it once or signal rejection."
  (when (functionp protocol)
    (setf handler protocol
          protocol (or (protocol-name handler)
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
               ((gethash name (handlers node)) :busy)
               (t (setf (gethash name (handlers node))
                        (bt2:make-thread
                         (lambda () (serve-protocol node name handler executor on-error))
                         :name (format nil "libp2p ~A" name))))))
       :register-protocol))
    protocol))
