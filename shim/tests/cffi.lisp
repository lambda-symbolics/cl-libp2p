(require :asdf)
(asdf:load-system :cffi)
(defpackage #:clp2p-smoke (:use #:cl #:cffi))
(in-package #:clp2p-smoke)

(load-foreign-library (truename (first (uiop:command-line-arguments))))
(assert (= 4 (foreign-funcall "clp2p_abi_version" :uint32)))

(defconstant +open+ 2)
(defconstant +accept+ 3)
(defconstant +complete+ 1)
(defconstant +event-size+ 152)
(defconstant +max-text+ 512)
(defconstant +max-io+ 65536)

(define-condition shim-error (error)
  ((status :initarg :status :reader status))
  (:report (lambda (c s) (format s "Shim status ~D" (status c)))))

(defun checked (value)
  (if (minusp value) (error 'shim-error :status value) value))

(defmacro with-handle ((var form) &body body)
  `(let ((,var (checked ,form)))
     (unwind-protect (progn ,@body)
       (checked (foreign-funcall "clp2p_close" :int64 ,var :int64)))))

(defun submit (node op addr size proto length)
  (checked (foreign-funcall "clp2p_submit" :int64 node :uint32 op
                            :pointer addr :size size :pointer proto :size length
                            :uint32 5000 :int64)))

(defun completion (node request)
  (with-foreign-object (event :int64 (ceiling +event-size+ (foreign-type-size :int64)))
    (loop for n = (checked (foreign-funcall "clp2p_next_event" :int64 node
                                            :pointer event :size +event-size+
                                            :uint32 5000 :int64))
          do (assert (>= n (* 3 (foreign-type-size :int64))))
          when (= +complete+ (mem-aref event :int64 0))
            do (assert (= request (mem-aref event :int64 1)))
               (return (mem-aref event :int64 2)))))

(defun pinned-read-under-gc (from to)
  (let ((bytes (make-array 3 :element-type '(unsigned-byte 8) :initial-element 7)))
    (flet ((read-one (ptr timeout)
             (foreign-funcall "clp2p_read" :int64 to :pointer ptr :size 1
                              :uint32 timeout :int64)))
      (let ((reader (sb-thread:make-thread
                     (lambda ()
                       (with-pointer-to-vector-data (ptr bytes)
                         (loop for n = (read-one (inc-pointer ptr 1) 5000)
                               unless (= n -5) return n))))))
        (unwind-protect
             (with-foreign-object (probe :uint8)
               ;; BUSY means the other reader has entered Rust with BYTES pinned.
               (loop repeat 1000
                     for status = (read-one probe 0)
                     when (= status -5) return t
                     do (assert (= status -4)) (sleep 0.001)
                     finally (error "Reader never acquired the stream"))
               (sb-ext:gc :full t)
               (assert (= -5 (read-one probe 0)))
               (setf (mem-ref probe :uint8) 42)
               (assert (= 1 (foreign-funcall "clp2p_write" :int64 from :pointer probe
                                             :size 1 :uint32 5000 :int64))))
          (assert (= 1 (sb-thread:join-thread reader))))
        (assert (equalp bytes #(7 42 7)))))))

(defun transfer (from to)
  (let ((size +max-io+))
    (with-foreign-objects ((input :uint8 size) (output :uint8 size))
      (dotimes (i size) (setf (mem-aref input :uint8 i) (mod i 256)))
      (loop with pos = 0 while (< pos size)
            do (let ((n (checked (foreign-funcall "clp2p_write" :int64 from
                                                  :pointer (inc-pointer input pos)
                                                  :size (- size pos) :uint32 5000 :int64))))
                 (assert (<= 1 n (- size pos)))
                 (incf pos n)))
      (sb-ext:gc :full t)
      (loop with pos = 0 while (< pos size)
            do (let* ((cap (min 4096 (- size pos)))
                      (n (checked (foreign-funcall "clp2p_read" :int64 to
                                                   :pointer (inc-pointer output pos)
                                                   :size cap :uint32 5000 :int64))))
                 (assert (<= 1 n cap))
                 (incf pos n)))
      (dotimes (i size)
        (assert (= (mem-aref input :uint8 i) (mem-aref output :uint8 i)))))))

(let ((listen "/ip4/127.0.0.1/tcp/0") (name "/clp2p/lisp/1"))
  (with-foreign-string (proto name)
    (with-handle (server (foreign-funcall "clp2p_node_new" :string listen :size (length listen) :int64))
      (with-handle (client (foreign-funcall "clp2p_node_new" :pointer (null-pointer) :size 0 :int64))
        (checked (foreign-funcall "clp2p_register" :int64 server :pointer proto :size (length name) :int64))
        (with-foreign-object (addr :uint8 +max-text+)
          (let* ((n (checked (foreign-funcall "clp2p_node_address" :int64 server
                                              :pointer addr :size +max-text+ :int64)))
                 (accept (submit server +accept+ (null-pointer) 0 proto (length name)))
                 (open (submit client +open+ addr n proto (length name))))
            (with-handle (out (completion client open))
              (with-handle (in (completion server accept))
                (pinned-read-under-gc out in)
                (transfer out in)
                (transfer in out)))))))))
(format t "CFFI: bidirectional loopback with full GC passed~%")
