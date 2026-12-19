(defpackage #:cl-libp2p.ffi
  (:use #:cl #:cffi)
  (:export #:ensure-library #:new-node #:address #:peer #:register-protocol
           #:milliseconds #:completion-result
           #:connected-peers #:submit #:cancel #:receive #:transfer #:release))
(in-package #:cl-libp2p.ffi)

(defcfun "clp2p_abi_version" :uint32)
(defcfun "clp2p_node_new" :int64 (addr :pointer) (len :size))
(defcfun "clp2p_node_address" :int64 (node :int64) (dst :pointer) (cap :size))
(defcfun "clp2p_connected_peers" :int64 (node :int64) (dst :pointer) (cap :size))
(defcfun "clp2p_stream_peer" :int64 (stream :int64) (dst :pointer) (cap :size))
(defcfun "clp2p_register" :int64 (node :int64) (name :pointer) (len :size))
(defcfun "clp2p_submit" :int64 (node :int64) (op :uint32) (addr :pointer)
  (alen :size) (name :pointer) (len :size) (ms :uint32))
(defcfun "clp2p_cancel" :int64 (node :int64) (request :int64))
(defcfun "clp2p_next_event" :int64 (node :int64) (dst :pointer) (cap :size) (ms :uint32))
(defcfun "clp2p_read" :int64 (stream :int64) (dst :pointer) (cap :size) (ms :uint32))
(defcfun "clp2p_write" :int64 (stream :int64) (src :pointer) (len :size) (ms :uint32))
(defcfun "clp2p_close" :int64 (handle :int64))

(defun decode (value)
  "Return a nonnegative payload or a symbolic failure. Never signal a shim
failure here: the caller may still own the node lock."
  (if (minusp value)
      (case value
        (-1 :invalid) (-2 :stale-handle) (-3 :short-buffer) (-4 :timeout)
        (-5 :busy) (-6 :io) (-7 :closed) (-8 :unsupported) (-9 :panic)
        (-10 :cancelled) (otherwise :invalid-status))
      value))

(defun cancel (node request) (decode (clp2p-cancel node request)))
(defun release (handle) (decode (clp2p-close handle)))

(defconstant +forever+ #xffffffff)

(defun milliseconds (seconds)
  (unless seconds (return-from milliseconds +forever+))
  (check-type seconds (real 0 *))
  (let ((ms (ceiling (* 1000 (rational seconds)))))
    (check-type ms (integer 0 #xfffffffe))
    ms))

(defvar *library* nil)
(defvar *library-lock* (bt2:make-lock))

(defun ensure-library ()
  (bt2:with-lock-held (*library-lock*)
    (unless *library*
      (let* ((file (or (uiop:getenvp "CLP2P_LIBRARY")
                       (asdf:system-relative-pathname
                        "cl-libp2p" #+darwin "result/lib/libclp2p.dylib"
                                    #-darwin "result/lib/libclp2p.so")))
             (library (load-foreign-library (truename file)))
             (version (clp2p-abi-version)))
        (unless (= version 3)
          (error "Expected clp2p ABI 3, got ~D from ~A" version file))
        (setf *library* library)))))

;; The supported multiaddresses and protocol identifiers are ASCII. Never
;; derive the extent of an encoded buffer from a Unicode character count.
(defun valid-text-p (text)
  (and (stringp text) (<= (length text) 512)
       (every (lambda (c) (< 0 (char-code c) 128)) text)))

(defun new-node (address)
  (if (valid-text-p address)
      (with-foreign-string ((ptr size) address :encoding :ascii)
        (decode (clp2p-node-new ptr (1- size))))
      :invalid))

(defun register-protocol (node name)
  (if (valid-text-p name)
      (with-foreign-string ((ptr size) name :encoding :ascii)
        (decode (clp2p-register node ptr (1- size))))
      :invalid))

(defun submit (node operation address name ms)
  (if (and (valid-text-p address) (valid-text-p name))
      (with-foreign-string ((addr alen) address :encoding :ascii)
        (with-foreign-string ((proto plen) name :encoding :ascii)
          (decode (clp2p-submit node (ecase operation (:connect 1) (:open 2) (:accept 3))
                                addr (1- alen) proto (1- plen) ms))))
      :invalid))

(defun read-text (fn handle &optional (capacity 512))
  (with-foreign-object (ptr :uint8 capacity)
    (let ((n (funcall fn handle ptr capacity)))
      (cond ((minusp n) (decode n))
            ((> n capacity) (error "Invalid text length ~D" n))
            (t (foreign-string-to-lisp ptr :count n :encoding :ascii))))))

(defun address (handle) (read-text #'clp2p-node-address handle))
(defun peer (handle) (read-text #'clp2p-stream-peer handle))
(defun connected-peers (handle) (read-text #'clp2p-connected-peers handle (* 32 129)))

(defun completion-result (operation result)
  "Check the payload against the original request before creating a stream."
  (cond ((keywordp result) result)
        ((eq operation :connect) (if (zerop result) t :invalid-completion))
        ((and (member operation '(:open :accept)) (plusp result)) result)
        (t :invalid-completion)))

(defun decode-event (kind id result peer)
  (case kind
    (1 (when (and (plusp id) (null peer))
         (return-from decode-event (values :complete id (decode result)))))
    ((2 3 4)
     (when (and (zerop id) (zerop result) (if (= kind 4) (null peer) peer))
       (return-from decode-event
         (values (ecase kind (2 :connected) (3 :disconnected) (4 :overflow)) nil nil peer)))))
  (values :failure nil :invalid-event))

(defun receive (node)
  ;; Native int64 fields followed by at most 128 peer ID bytes.
  (with-foreign-object (ptr :int64 19)
    (let ((n (clp2p-next-event node ptr 152 +forever+)))
      (cond ((minusp n) (values :failure nil (decode n)))
            ((not (<= 24 n 152)) (values :failure nil :invalid-event))
            (t (decode-event (mem-aref ptr :int64 0)
                             (mem-aref ptr :int64 1)
                             (mem-aref ptr :int64 2)
                             (when (> n 24)
                               (foreign-string-to-lisp (inc-pointer ptr 24)
                                                       :count (- n 24) :encoding :ascii))))))))

(defun transfer (handle direction bytes start end ms)
  (check-type bytes (simple-array (unsigned-byte 8) (*)))
  (unless (and (integerp start) (integerp end) (<= 0 start end (length bytes))
               (<= (- end start) 65536))
    (return-from transfer :invalid))
  (let ((fn (ecase direction (:read #'clp2p-read) (:write #'clp2p-write))))
    (decode (if (= start end)
                (funcall fn handle (null-pointer) 0 ms)
                (with-pointer-to-vector-data (ptr bytes)
                  (funcall fn handle (inc-pointer ptr start) (- end start) ms))))))
