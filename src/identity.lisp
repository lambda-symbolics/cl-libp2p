(in-package #:cl-libp2p.ffi)

(defcfun "clp2p_identity_generate" :int64 (path :pointer) (len :size))
(defcfun "clp2p_identity_copy" :int64 (source :pointer) (len :size)
  (destination :pointer) (dlen :size))

(defun generate-identity (path)
  (with-foreign-string ((ptr len) path :encoding :utf-8)
    (decode (clp2p-identity-generate ptr (1- len)))))

(defun copy-identity (source destination)
  (with-foreign-string ((src len) source :encoding :utf-8)
    (with-foreign-string ((dst dlen) destination :encoding :utf-8)
      (decode (clp2p-identity-copy src (1- len) dst (1- dlen))))))

(in-package #:cl-libp2p)

(defun identity-path (path)
  ;; Resolve relative paths without following a symlink at the destination.
  (check-type path (or pathname string))
  (let ((file (uiop:ensure-absolute-pathname path (uiop:getcwd))))
    (unless (and (uiop:file-pathname-p file) (not (wild-pathname-p file)))
      (error 'p2p-error :operation :identity-path :status :invalid))
    (uiop:native-namestring file)))

(defun generate-identity (destination)
  "Create a private Ed25519 key file and return DESTINATION. Fail if it exists."
  (ffi:ensure-library)
  (checked (ffi:generate-identity (identity-path destination)) :generate-identity)
  destination)

(defun copy-identity (source destination operation)
  (ffi:ensure-library)
  (checked (ffi:copy-identity (identity-path source) (identity-path destination)) operation)
  destination)

(defun import-identity (source destination)
  "Validate an Ed25519 libp2p protobuf file and install it at a new DESTINATION."
  (copy-identity source destination :import-identity))

(defun export-identity (source destination)
  "Back up an identity file to a new private DESTINATION in libp2p protobuf format."
  (copy-identity source destination :export-identity))
