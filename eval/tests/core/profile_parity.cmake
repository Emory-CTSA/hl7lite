# ctest driver for eval/parity/profile_parity.py (REQ-021): runs the script on the synthetic list and checks that it reports the
# agreement the committed Emory profile has with the legacy Python, and that it detects a profile that differs.
# Needs an interpreter with numpy and pandas and the hl7lite v0.2.0 ref (tools/hl7lite_ref.sh); otherwise SKIPPED
# (ctest SKIP_REGULAR_EXPRESSION "SKIP:").
#   -DPYTHON=... -DSCRIPT=... -DTOOL=... -DLIST=... -DPROFILE=... -DOTHER_PROFILE=... -DMODE=agree|detect -DROOT=...
if(NOT PYTHON)
  message("SKIP: no python interpreter found (set HL7CORE_PARITY_PYTHON to the repo .venv python)")
  return()
endif()
execute_process(COMMAND ${PYTHON} -c "import numpy, pandas"
                WORKING_DIRECTORY ${ROOT} RESULT_VARIABLE have OUTPUT_QUIET ERROR_QUIET)
if(NOT have EQUAL 0)
  message("SKIP: ${PYTHON} cannot import numpy and pandas (the hl7lite v0.2.0 oracle needs them)")
  return()
endif()
execute_process(COMMAND ${ROOT}/tools/hl7lite_ref.sh 0.2.0
                WORKING_DIRECTORY ${ROOT} RESULT_VARIABLE have OUTPUT_QUIET ERROR_QUIET)
if(NOT have EQUAL 0)
  message("SKIP: hl7lite v0.2.0 baseline checkout unavailable (tools/hl7lite_ref.sh 0.2.0)")
  return()
endif()

if(MODE STREQUAL "agree")
  set(profile ${PROFILE})
else()
  set(profile ${OTHER_PROFILE})
endif()
execute_process(COMMAND ${PYTHON} ${SCRIPT} ${LIST} --profile ${profile} --tool ${TOOL}
                WORKING_DIRECTORY ${ROOT} RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
string(STRIP "${out}" out)
message("${out}")
if(MODE STREQUAL "agree")
  if(NOT rc EQUAL 0 OR NOT out MATCHES "agree=[0-9]+ differ=0 both_error=[0-9]+ one_error=0 lines=37")
    message(FATAL_ERROR "profile_parity.py: expected full agreement on 37 lines (rc=${rc}) ${err}")
  endif()
  if(NOT out MATCHES "both_error=[1-9]")
    message(FATAL_ERROR "profile_parity.py: the list should contain error lines that both sides reject")
  endif()
  if(out MATCHES "ICU")  # counts only: no input text unless --show
    message(FATAL_ERROR "profile_parity.py printed input text without --show")
  endif()
else()
  if(rc EQUAL 0 OR NOT out MATCHES "first disagreeing lines:")
    message(FATAL_ERROR "profile_parity.py did not detect a differing profile (rc=${rc})")
  endif()
endif()
