(in-package #:cl-libp2p)

(defclass request ()
  ((node :initarg :node :reader request-node)
   (id :initform nil :initarg :id :reader request-id)
   (operation :initarg :operation :reader operation)
   (ready :initform (bt2:make-condition-variable) :reader ready)
   (abandoned :initform nil :accessor abandoned)
   ;; NIL means pending. Otherwise T, a peer stream, or a symbolic failure.
   (result :initform nil :accessor result)))

(defun settle (request value)
  (setf (result request) value)
  (bt2:condition-broadcast (ready request)))

(defun shutdown (node reason)
  ;; Exactly one caller owns the native close. Never join under the node lock.
  (when (bt2:with-lock-held ((node-lock node))
          (unless (failure node)
            (setf (failure node) reason (event-count node) 0)
            (fill (events node) nil)
            (bt2:condition-broadcast (stopping node))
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
      (remhash id (requests node))
      ;; Return unclaimed handles to the dispatcher for release outside NODE-LOCK.
      (when (abandoned request)
        (bt2:condition-broadcast (ready request))
        (return-from complete (and (integerp value) value)))
      (settle request (if (integerp value)
                          (make-instance 'peer-stream :node node :handle value)
                          value))
      nil)))

(defun enqueue (node kind peer)
  ;; Reserve the final position for a gap marker. Never block completions
  ;; behind an application that isn't reading peer events.
  (let* ((size (event-count node))
         (tail (mod (+ (event-head node) size) +event-capacity+))
         (queue (events node)))
    (when (= size +event-capacity+) (return-from enqueue))
    (when (= size (1- +event-capacity+)) (setf kind :overflow))
    (when (and (eq kind :overflow) (plusp size)
               (typep (aref queue (mod (1- tail) +event-capacity+)) 'event-overflow))
      (return-from enqueue))
    (setf (aref queue tail)
          (ecase kind
            (:connected (make-instance 'peer-connected :peer (make-peer peer)))
            (:disconnected (make-instance 'peer-disconnected :peer (make-peer peer)))
            (:overflow (make-instance 'event-overflow))))
    (incf (event-count node))
    (bt2:condition-notify (available node))))

(defun dequeue (node)
  (when (plusp (event-count node))
    (let ((head (event-head node)))
      (prog1 (aref (events node) head)
        (setf (aref (events node) head) nil
              (event-head node) (mod (1+ head) +event-capacity+))
        (decf (event-count node))))))

(defun dispatch (node)
  (let ((reason :closed))
    (unwind-protect
         (handler-case
             (loop
               (multiple-value-bind (kind id status peer) (ffi:receive (handle node))
                 (let ((outcome
                         (bt2:with-lock-held ((node-lock node))
                           (cond ((failure node) (return))
                                 ((eq kind :failure) (setf reason status) (return))
                                 ((eq kind :complete) (complete node id status))
                                 (t (unless (eq kind :overflow)
                                      (record-transition node kind peer))
                                    (enqueue node kind peer) nil)))))
                   (cond ((integerp outcome) (ffi:release outcome))
                         (outcome (setf reason outcome) (return))))))
           (error () (setf reason :dispatcher-error)))
      (shutdown node reason))))

(defun service (node operation &optional (arg "") data)
  (checked (ffi:service (handle node) operation arg data) operation))

(defun make-node (&key (listen "") identity services)
  "Listen or dial with a fresh identity or a persistent key file."
  (ffi:ensure-library)
  (let ((id (checked (ffi:new-node (address-string listen)
                                    (if identity (identity-path identity) "") services)
                     :make-node))
        (started nil))
    (unwind-protect
         (let* ((address (checked (ffi:address id) :node-address))
                (node (make-instance 'node :handle id :peer (make-peer address))))
           (setf (dispatcher node) (bt2:make-thread (lambda () (dispatch node))
                                                   :name "cl-libp2p dispatcher")
                 started t)
           node)
      (unless started (ffi:release id)))))

(defun close-node (node)
  "Stop the node and join its dispatcher and acceptors. Safe to repeat."
  (let* ((owner (shutdown node :closed))
         (current (bt2:current-thread))
         (threads (bt2:with-lock-held ((registration-lock node))
                    (cons (dispatcher node)
                          (loop for thread being the hash-values of (handlers node)
                                collect thread)))))
    ;; Concurrent internal closers must not join each other in a cycle.
    ;; External callers always drain the threads, even after dispatcher failure.
    (when (or owner (not (member current threads)))
      (dolist (thread threads)
        (unless (eq thread current) (bt2:join-thread thread))))
    owner))

(defmacro with-node ((var &rest options) &body body)
  `(let ((,var (make-node ,@options)))
     (unwind-protect (progn ,@body) (close-node ,var))))

(defun register-name (node name)
  (check-type node node)
  (checked (ffi:register-protocol (handle node) name) :register-protocol)
  name)

(defun submit (request address name timeout)
  (let ((ms (ffi:milliseconds timeout))
        (node (request-node request))
        (operation (operation request)))
    (checked
     (bt2:with-lock-held ((node-lock node))
       (or (failure node)
           (let ((id (ffi:submit (handle node) operation address name ms)))
             (if (keywordp id) id
                 ;; Publish both references together, before dispatch can run.
                 (flet ((publish ()
                          (setf (slot-value request 'id) id
                                (gethash id (requests node)) request)))
                   #+sbcl (sb-sys:without-interrupts (publish))
                   #-sbcl (publish))))))
     operation)
    (unless (eq operation :accept) (record-dial node address))
    request))

(defun connect-async (node address &key (timeout 10))
  (submit (make-instance 'request :node node :operation :connect) (address-string address) "" timeout))

(defun open-stream-async (node address protocol &key (timeout 10))
  (submit (make-instance 'request :node node :operation :open) (address-string address) protocol timeout))

(defun accept-stream-async (node protocol &key timeout)
  (submit (make-instance 'request :node node :operation :accept) "" protocol timeout))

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
    (if value (checked value (operation request)) (checked :timeout :await))))

(defun next-event (node &key timeout)
  "Take one unsolicited event. Return NIL after TIMEOUT seconds. Zero polls."
  (checked (wait-for node (available node) timeout
                     (lambda () (or (failure node) (dequeue node))))
           :next-event))

(defmacro do-events ((event node &key timeout) &body body)
  "Consume events until timeout or node shutdown. RETURN exits early."
  (let ((source (gensym)) (seconds (gensym)))
    `(let ((,source ,node) (,seconds ,timeout))
       (loop for ,event = (handler-case (next-event ,source :timeout ,seconds)
                            (closed () nil))
             while ,event do (locally ,@body)))))

(defun discard-request (request)
  (let* ((node (request-node request))
         (value (bt2:with-lock-held ((node-lock node))
                  (unless (result request)
                    (setf (abandoned request) t)
                    (ffi:cancel (handle node) (request-id request)))
                  (result request))))
    (when (typep value 'peer-stream) (close value))))

(defmacro with-private-request ((var node operation address protocol timeout) &body body)
  "Own the request before submission, through normal return from BODY."
  (let ((done (gensym "CLAIMED")))
    `(let ((,var (make-instance 'request :node ,node :operation ,operation)) (,done nil))
       (unwind-protect
            (progn
              (submit ,var ,address ,protocol ,timeout)
              (multiple-value-prog1 (progn ,@body) (setf ,done t)))
         (when (and (request-id ,var) (not ,done)) (discard-request ,var))))))

(defun connect (node address &key (timeout 10))
  (with-private-request (r node :connect (address-string address) "" timeout) (await r)))

(defun open-stream (node address protocol &key (timeout 10))
  (with-private-request (r node :open (address-string address) protocol timeout) (await r)))

(defun accept-stream (node protocol &key timeout)
  (with-private-request (r node :accept "" protocol timeout) (await r)))
