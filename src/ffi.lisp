(defpackage #:cl-libp2p.ffi
  (:use #:cl #:cffi)
  (:export #:ensure-library #:new-node #:address #:peer #:register-protocol
           #:generate-identity #:copy-identity #:service
           #:milliseconds #:completion-result #:+max-transfer+ #:+max-text+ #:+max-peer-id+
           #:connected-peers #:submit #:cancel #:receive #:transfer #:release))
(in-package #:cl-libp2p.ffi)

(defconstant +abi-version+ 5)
(defconstant +max-transfer+ 65536)
(defconstant +max-text+ 512)
(defconstant +max-peer-id+ 128)
(defconstant +max-peers+ 32)
(defconstant +header-bytes+ (* 3 8))
(defconstant +event-bytes+ (+ +header-bytes+ +max-peer-id+))
(defconstant +event-words+ (ceiling +event-bytes+ 8))

(defcenum operation (:connect 1) (:open 2) (:accept 3))
(defcenum event-kind (:complete 1) (:connected 2) (:disconnected 3) (:overflow 4))
(defcfun "clp2p_abi_version" :uint32)
(defcfun "clp2p_node_configured" :int64 (addr :pointer) (len :size)
  (path :pointer) (plen :size) (flags :uint32))
(defcfun "clp2p_service" :int64 (node :int64) (op :pointer) (olen :size)
  (arg :pointer) (alen :size) (data :pointer) (len :size) (dst :pointer) (cap :size))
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
        (unless (= version +abi-version+)
          (error "Expected clp2p ABI ~D, got ~D from ~A" +abi-version+ version file))
        (setf *library* library)))))

;; The supported multiaddresses and protocol identifiers are ASCII. Never
;; derive the extent of an encoded buffer from a Unicode character count.
(defun valid-text-p (text)
  (and (stringp text) (<= (length text) +max-text+)
       (every (lambda (c) (< 0 (char-code c) 128)) text)))

(defbitfield services (:mdns 1) (:kad 2) (:autonat 4) (:dcutr 8)
                      (:relay-server 16) (:gossipsub 32))

(defun new-node (address path services)
  (unless (valid-text-p address) (return-from new-node :invalid))
  (with-foreign-string ((ptr size) address :encoding :ascii)
    (with-foreign-string ((file n) path :encoding :utf-8)
      (decode (clp2p-node-configured ptr (1- size) file (1- n)
                                     (foreign-bitfield-value 'services services))))))

(defun service (node operation arg data)
  (unless (and (valid-text-p operation) (valid-text-p arg)
               (or (null data) (typep data '(simple-array (unsigned-byte 8) (*))))
               (<= (length data) +max-transfer+))
    (return-from service :invalid))
  (with-foreign-string ((op olen) operation :encoding :ascii)
    (with-foreign-string ((ptr n) arg :encoding :ascii)
      (with-foreign-object (out :uint8 +max-transfer+)
        (flet ((invoke (src)
                 (decode (clp2p-service node op (1- olen) ptr (1- n) src (length data)
                                         out +max-transfer+))))
          (let ((size (if (zerop (length data)) (invoke (null-pointer))
                          (with-pointer-to-vector-data (src data) (invoke src)))))
            (cond ((keywordp size) size)
                  ((> size +max-transfer+) :invalid-status)
                  (t (foreign-array-to-lisp out (list :array :uint8 size)
                                            :element-type '(unsigned-byte 8))))))))))

(defun register-protocol (node name)
  (if (valid-text-p name)
      (with-foreign-string ((ptr size) name :encoding :ascii)
        (decode (clp2p-register node ptr (1- size))))
      :invalid))

(defun submit (node operation address name ms)
  (if (and (valid-text-p address) (valid-text-p name))
      (with-foreign-string ((addr alen) address :encoding :ascii)
        (with-foreign-string ((proto plen) name :encoding :ascii)
          (decode (clp2p-submit node (foreign-enum-value 'operation operation)
                                addr (1- alen) proto (1- plen) ms))))
      :invalid))

(defun read-text (fn handle &optional (capacity +max-text+))
  (with-foreign-object (ptr :uint8 capacity)
    (let ((n (funcall fn handle ptr capacity)))
      (cond ((minusp n) (decode n))
            ((> n capacity) (error "Invalid text length ~D" n))
            (t (foreign-string-to-lisp ptr :count n :encoding :ascii))))))

(defun address (handle) (read-text #'clp2p-node-address handle))
(defun peer (handle) (read-text #'clp2p-stream-peer handle))
(defun connected-peers (handle)
  (read-text #'clp2p-connected-peers handle (* +max-peers+ (1+ +max-peer-id+))))

(defun completion-result (operation result)
  "Check the payload against the original request before creating a stream."
  (cond ((keywordp result) result)
        ((eq operation :connect) (if (zerop result) t :invalid-completion))
        ((and (member operation '(:open :accept)) (plusp result)) result)
        (t :invalid-completion)))

(defun decode-event (kind id result peer)
  (let ((event (foreign-enum-keyword 'event-kind kind :errorp nil)))
    (case event
      (:complete
       (when (and (plusp id) (null peer))
         (return-from decode-event (values event id (decode result)))))
      ((:connected :disconnected :overflow)
       (when (and (zerop id) (zerop result) (if (eq event :overflow) (null peer) peer))
         (return-from decode-event (values event nil nil peer))))))
  (values :failure nil :invalid-event))

(defun receive (node)
  ;; Native int64 fields followed by at most 128 peer ID bytes.
  (with-foreign-object (ptr :int64 +event-words+)
    (let ((n (clp2p-next-event node ptr +event-bytes+ +forever+)))
      (cond ((minusp n) (values :failure nil (decode n)))
            ((not (<= +header-bytes+ n +event-bytes+)) (values :failure nil :invalid-event))
            (t (decode-event (mem-aref ptr :int64 0)
                             (mem-aref ptr :int64 1)
                             (mem-aref ptr :int64 2)
                             (when (> n +header-bytes+)
                               (foreign-string-to-lisp (inc-pointer ptr +header-bytes+)
                                                       :count (- n +header-bytes+) :encoding :ascii))))))))

(defun transfer (handle direction bytes start end ms)
  (check-type bytes (simple-array (unsigned-byte 8) (*)))
  (unless (and (integerp start) (integerp end) (<= 0 start end (length bytes))
               (<= (- end start) +max-transfer+))
    (return-from transfer :invalid))
  (let ((fn (ecase direction (:read #'clp2p-read) (:write #'clp2p-write))))
    (decode (if (= start end)
                (funcall fn handle (null-pointer) 0 ms)
                (with-pointer-to-vector-data (ptr bytes)
                  (funcall fn handle (inc-pointer ptr start) (- end start) ms))))))
