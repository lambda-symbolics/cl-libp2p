(defpackage #:cl-libp2p
  (:nicknames #:p2p)
  (:use #:cl)
  (:local-nicknames (#:ffi #:cl-libp2p.ffi) (#:gray #:trivial-gray-streams))
  (:shadow #:with-open-stream)
  (:export #:node #:make-node #:with-node #:node-address #:close-node
           #:with-open-stream #:with-accepted-stream #:define-protocol #:do-events
           #:multiaddress #:address-string #:make-peer #:peer-id #:addresses #:connected-peers
           #:timeout #:closed #:busy #:cancelled
           #:register-protocol #:connect #:connect-async
           #:open-stream #:open-stream-async #:accept-stream #:accept-stream-async
           #:peer-stream #:stream-peer #:read-octets #:write-octets #:close-stream
           #:request #:request-id #:request-ready-p #:await #:cancel
           #:next-event #:event #:peer-connected #:peer-disconnected #:event-overflow #:peer
           #:p2p-error #:error-status #:error-operation #:p2p-timeout #:p2p-closed
           #:p2p-busy #:p2p-cancelled #:unsupported-protocol))
(in-package #:cl-libp2p)

(define-condition p2p-error (error)
  ((status :initarg :status :reader error-status)
   (operation :initarg :operation :reader error-operation))
  (:report (lambda (c s)
             (format s "libp2p ~A: ~A" (error-operation c) (error-status c)))))
(define-condition p2p-timeout (p2p-error) ())
(define-condition p2p-closed (p2p-error) ())
(define-condition p2p-busy (p2p-error) ())
(define-condition p2p-cancelled (p2p-error) ())
(define-condition timeout (p2p-timeout) ())
(define-condition closed (p2p-closed) ())
(define-condition busy (p2p-busy) ())
(define-condition cancelled (p2p-cancelled) ())
(define-condition unsupported-protocol (p2p-error) ())

(defun checked (value operation)
  (when (keywordp value)
    (error (case value
             ((:stale-handle :closed) 'closed) (:timeout 'timeout) (:busy 'busy)
             (:unsupported 'unsupported-protocol) (:cancelled 'cancelled) (t 'p2p-error))
           :operation operation :status value))
  value)

(defclass node ()
  ((handle :initarg :handle :reader handle)
   (lock :initform (bt2:make-lock) :reader node-lock)
   (dispatcher :accessor dispatcher)
   (failure :initform nil :accessor failure)
   (requests :initform (make-hash-table) :reader requests)
   (handlers :initform (make-hash-table :test 'equal) :reader handlers)
   (events :initform nil :accessor events)
   (available :initform (bt2:make-condition-variable) :reader available)))

(defclass peer-stream (gray:fundamental-binary-input-stream gray:fundamental-binary-output-stream)
  ((handle :initarg :handle :reader handle)
   (node :initarg :node :reader stream-node)))

(defstruct (multiaddress (:constructor %address (text)))
  (text "" :type string :read-only t))

(defstruct (peer (:constructor %peer (id address)) (:conc-name %peer-))
  (id "" :type string :read-only t)
  (address nil :type (or null multiaddress) :read-only t))

(defun address-string (address)
  (etypecase address
    (string address)
    (multiaddress (copy-seq (multiaddress-text address)))
    (peer (if (%peer-address address)
              (address-string (%peer-address address))
              (concatenate 'string "/p2p/" (%peer-id address))))))

(defclass request ()
  ((node :initarg :node :reader request-node)
   (id :initarg :id :reader request-id)
   (operation :initarg :operation :reader operation)
   (ready :initform (bt2:make-condition-variable) :reader ready)
   ;; NIL means pending. Otherwise T, a peer stream, or a symbolic failure.
   (result :initform nil :accessor result)))

(defclass event () ())
(defclass peer-event (event) ((peer :initarg :peer :reader peer)))
(defclass peer-connected (peer-event) ())
(defclass peer-disconnected (peer-event) ())
(defclass event-overflow (event) ())

(defun settle (request value)
  (setf (result request) value)
  (bt2:condition-broadcast (ready request)))

(defun shutdown (node reason)
  ;; Exactly one caller owns the native close. Never join under the node lock.
  (when (bt2:with-lock-held ((node-lock node))
          (unless (failure node)
            (setf (failure node) reason (events node) nil)
            (loop for request being the hash-values of (requests node)
                  do (settle request reason))
            (clrhash (requests node))
            (bt2:condition-broadcast (available node))
            t))
    (ffi:release (handle node))
    t))

(defun complete (node id status)
  (let ((request (gethash id (requests node))))
    (unless request (return-from complete :invalid-completion))
    (let ((value (ffi:completion-result (operation request) status)))
      ;; A malformed completion may have allocated an unaccounted handle.
      ;; Fail the whole node so native shutdown also releases that handle.
      (when (eq value :invalid-completion) (return-from complete value))
      (settle request (if (integerp value)
                          (make-instance 'peer-stream :node node :handle value)
                          value))
      (remhash id (requests node))
      nil)))

(defun enqueue (node kind peer)
  ;; Reserve the final position for a gap marker. Never block completions
  ;; behind an application that isn't reading peer events.
  (let ((size (length (events node))))
    (when (< size 64)
      (let ((event (ecase (if (= size 63) :overflow kind)
                     (:connected (make-instance 'peer-connected :peer peer))
                     (:disconnected (make-instance 'peer-disconnected :peer peer))
                     (:overflow (make-instance 'event-overflow)))))
        (setf (events node) (nconc (events node) (list event)))
        (bt2:condition-notify (available node))))))

(defun dispatch (node)
  (let ((reason :closed))
    (unwind-protect
         (handler-case
             (loop
               (multiple-value-bind (kind id status peer) (ffi:receive (handle node))
                 (bt2:with-lock-held ((node-lock node))
                   (cond ((failure node) (return))
                        ((eq kind :failure) (setf reason status) (return))
                        ((eq kind :complete)
                         (let ((problem (complete node id status)))
                           (when problem (setf reason problem) (return))))
                         (t (enqueue node kind peer))))))
           (error (c) (setf reason c)))
      (shutdown node reason))))

(defun make-node (&key (listen ""))
  "Create a fresh identity. Omit LISTEN for a dial-only node."
  (ffi:ensure-library)
  (let ((id (checked (ffi:new-node (address-string listen)) :make-node)) (started nil))
    (unwind-protect
         (let ((node (make-instance 'node :handle id)))
           (setf (dispatcher node) (bt2:make-thread (lambda () (dispatch node))
                                                   :name "cl-libp2p dispatcher")
                 started t)
           node)
      (unless started (ffi:release id)))))

(defun close-node (node)
  "Stop the node and wake pending callers. Safe to repeat."
  (when (shutdown node :closed)
    (bt2:join-thread (dispatcher node))
    t))

(defmacro with-node ((var &rest options) &body body)
  `(let ((,var (make-node ,@options)))
     (unwind-protect (progn ,@body) (close-node ,var))))

(defun node-address (node)
  (check-type node node)
  (checked (ffi:address (handle node)) :node-address))

(defun register-name (node name)
  (check-type node node)
  (checked (ffi:register-protocol (handle node) name) :register-protocol)
  name)

(defun check-result (value operation)
  (if (typep value 'condition) (error value) (checked value operation)))

(defun submit (node operation address name timeout)
  (let ((ms (ffi:milliseconds timeout)))
    ;; Publish the request before the dispatcher can process its result.
    (check-result
     (bt2:with-lock-held ((node-lock node))
       (or (failure node)
           (let ((id (ffi:submit (handle node) operation address name ms)))
             (if (keywordp id) id
                 (setf (gethash id (requests node))
                       (make-instance 'request :node node :operation operation :id id))))))
     operation)))

(defun connect-async (node address &key (timeout 10))
  (submit node :connect (address-string address) "" timeout))

(defun open-stream-async (node address protocol &key (timeout 10))
  (submit node :open (address-string address) protocol timeout))

(defun accept-stream-async (node protocol &key timeout)
  (submit node :accept "" protocol timeout))

(defun request-ready-p (request)
  (bt2:with-lock-held ((node-lock (request-node request)))
    (not (null (result request)))))

(defun cancel (request)
  "Return true if cancellation won the race with completion."
  (let* ((node (request-node request))
         (status (bt2:with-lock-held ((node-lock node))
                   (unless (result request)
                     (ffi:cancel (handle node) (request-id request))))))
    (when (and status (not (eq status :stale-handle)))
      (checked status :cancel)
      t)))

(defun wait-for (node condition timeout take)
  ;; Recheck on every wakeup, including spurious ones, against one deadline.
  (check-type timeout (or null (real 0 *)))
  (let ((deadline (when timeout (+ (get-internal-real-time)
                                    (ceiling (* timeout internal-time-units-per-second))))))
    (bt2:with-lock-held ((node-lock node))
      (loop for value = (funcall take)
            when value return value
            do (let ((left (when deadline (- deadline (get-internal-real-time)))))
                 (when (and left (not (plusp left))) (return nil))
                 (bt2:condition-wait condition (node-lock node)
                                     :timeout (when left (/ left internal-time-units-per-second))))))))

(defun await (request &key timeout)
  "Wait for a result. A local wait timeout leaves the request pending."
  (let ((value (wait-for (request-node request) (ready request) timeout
                         (lambda () (result request)))))
    (if value (check-result value (operation request)) (checked :timeout :await))))

(defun next-event (node &key timeout)
  "Take one unsolicited event. Return NIL after TIMEOUT seconds. Zero polls."
  (check-result (wait-for node (available node) timeout
                          (lambda () (or (failure node) (pop (events node)))))
                :next-event))

(defmacro do-events ((event node &key timeout) &body body)
  "Consume events until timeout or node shutdown. RETURN exits early."
  (let ((source (gensym)) (seconds (gensym)))
    `(let ((,source ,node) (,seconds ,timeout))
       (loop for ,event = (handler-case (next-event ,source :timeout ,seconds)
                            (closed () nil))
             while ,event do (locally ,@body)))))

(defun discard-request (request)
  ;; Collection can beat cancellation before the dispatcher acquires NODE-LOCK.
  ;; Drain the private request in either case, without signalling its error
  ;; over the original nonlocal exit. Never do this for a shared async wait.
  (let ((node (request-node request)))
    (bt2:with-lock-held ((node-lock node))
      (unless (result request)
        (ffi:cancel (handle node) (request-id request))))
    (let ((value (wait-for node (ready request) nil (lambda () (result request)))))
      (when (typep value 'peer-stream) (close value)))))

(defmacro with-private-request ((var submission) &body body)
  "Own a synchronous request until BODY returns normally."
  (let ((done (gensym "CLAIMED")))
    `(let ((,var nil) (,done nil))
       (unwind-protect
            (progn
              ;; Publish the owner before allowing an asynchronous interrupt.
              #+sbcl (sb-sys:without-interrupts (setf ,var ,submission))
              #-sbcl (setf ,var ,submission)
              (multiple-value-prog1 (progn ,@body) (setf ,done t)))
         (when (and ,var (not ,done)) (discard-request ,var))))))

(defun connect (node address &key (timeout 10))
  (with-private-request (r (connect-async node address :timeout timeout)) (await r)))

(defun open-stream (node address protocol &key (timeout 10))
  (with-private-request (r (open-stream-async node address protocol :timeout timeout))
    (await r)))

(defun accept-stream (node protocol &key timeout)
  (with-private-request (r (accept-stream-async node protocol :timeout timeout)) (await r)))

(defun stream-peer (stream)
  (check-type stream peer-stream)
  (checked (ffi:peer (handle stream)) :stream-peer))

(defun close-stream (stream)
  (check-type stream peer-stream)
  (close stream))

(defun read-octets (stream bytes &key (start 0) (end (length bytes)) (timeout 10))
  "Read up to END - START octets. Return count, zero at EOF for nonempty spans."
  (check-type stream peer-stream)
  (checked (ffi:transfer (handle stream) :read bytes start end (ffi:milliseconds timeout)) :read))

(defun write-octets (stream bytes &key (start 0) (end (length bytes)) (timeout 10))
  "Return the number of octets accepted, possibly a partial write."
  (check-type stream peer-stream)
  (checked (ffi:transfer (handle stream) :write bytes start end (ffi:milliseconds timeout)) :write))
