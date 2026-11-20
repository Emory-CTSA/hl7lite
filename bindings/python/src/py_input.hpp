// The one message-input helper of hl7core._core / _bench (I7): a zero-copy view of a Python message.
#pragma once

#include <nanobind/nanobind.h>

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace hl7py {

// frugal: ISS-390
// bytes (PyBytes_AsStringAndSize), str (its UTF-8 cache, PyUnicode_AsUTF8AndSize) or any C-contiguous buffer (PyObject_GetBuffer,
// PyBUF_SIMPLE: memoryview, bytearray, mmap, ...). A buffer stays exported until release() or destruction, so a bytearray cannot be
// resized under the view. Valid while the source object is alive and the GIL is held.
class PyInput {
 public:
  PyInput() = default;
  explicit PyInput(nanobind::handle o) { open(o); }
  ~PyInput() { release(); }
  PyInput(const PyInput&) = delete;
  PyInput& operator=(const PyInput&) = delete;
  PyInput(PyInput&& o) noexcept : v_(o.v_), held_(o.held_), buf_(o.buf_) { o.held_ = false; }
  PyInput& operator=(PyInput&&) = delete;

  void open(nanobind::handle o) {
    release();
    PyObject* p = o.ptr();
    if (PyBytes_Check(p)) {
      char* d = nullptr;
      Py_ssize_t n = 0;
      if (PyBytes_AsStringAndSize(p, &d, &n) != 0) throw nanobind::python_error();
      v_ = {d, static_cast<std::size_t>(n)};
    } else if (PyUnicode_Check(p)) {
      Py_ssize_t n = 0;
      const char* d = PyUnicode_AsUTF8AndSize(p, &n);
      if (!d) throw nanobind::python_error();
      v_ = {d, static_cast<std::size_t>(n)};
    } else if (PyObject_CheckBuffer(p)) {
      if (PyObject_GetBuffer(p, &buf_, PyBUF_SIMPLE) != 0) throw nanobind::python_error();
      held_ = true;
      v_ = {static_cast<const char*>(buf_.buf), static_cast<std::size_t>(buf_.len)};
    } else {
      throw nanobind::type_error("message: str, bytes or a C-contiguous buffer expected");
    }
  }
  void release() noexcept {
    if (held_) PyBuffer_Release(&buf_);
    held_ = false;
    v_ = {};
  }
  std::string_view view() const { return v_; }
  const char* data() const { return v_.data(); }
  int64_t size() const { return static_cast<int64_t>(v_.size()); }

 private:
  std::string_view v_;
  bool held_ = false;
  Py_buffer buf_{};
};

}  // namespace hl7py
