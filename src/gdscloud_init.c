// ===========================================================
// gdscloud: Cloud Storage Access for GDS Files
//
// gdscloud_init.c: Package initialization and .Call registration
//
// Copyright (C) 2026    Xiuwen Zheng
//
// This file is part of gdscloud.
// LGPL-3 License
// ===========================================================

#include <R.h>
#include <Rinternals.h>
#include <R_ext/Rdynload.h>
#include <R_ext/GraphicsEngine.h>  // R_interrupts_pending
#include <curl/curl.h>

#ifdef _WIN32
#include <windows.h>
#else
#include <pthread.h>
#endif

#include "cloud_stream.h"


// External declarations from gdscloud.c
extern SEXP gdscloud_open_http(SEXP, SEXP, SEXP);
extern SEXP gdscloud_open_s3(SEXP, SEXP, SEXP, SEXP, SEXP, SEXP, SEXP, SEXP);
extern SEXP gdscloud_open_gcs(SEXP, SEXP, SEXP);
extern SEXP gdscloud_open_azure(SEXP, SEXP, SEXP, SEXP, SEXP, SEXP, SEXP, SEXP);
extern SEXP gdscloud_prepare_request(SEXP, SEXP, SEXP, SEXP);
extern SEXP gdscloud_set_options(SEXP, SEXP, SEXP);
extern SEXP gdscloud_cache_clear(void);
extern SEXP gdscloud_cache_info(void);
extern SEXP gdscloud_list_streams(void);


// .Call method table
static const R_CallMethodDef CallEntries[] = {
	{ "gdscloud_open_http",   (DL_FUNC) &gdscloud_open_http,   3 },
	{ "gdscloud_open_s3",     (DL_FUNC) &gdscloud_open_s3,     8 },
	{ "gdscloud_open_gcs",    (DL_FUNC) &gdscloud_open_gcs,    3 },
	{ "gdscloud_open_azure",  (DL_FUNC) &gdscloud_open_azure,  8 },
	{ "gdscloud_prepare_request", (DL_FUNC) &gdscloud_prepare_request, 4 },
	{ "gdscloud_set_options", (DL_FUNC) &gdscloud_set_options,  3 },
	{ "gdscloud_cache_clear", (DL_FUNC) &gdscloud_cache_clear,  0 },
	{ "gdscloud_cache_info",  (DL_FUNC) &gdscloud_cache_info,   0 },
	{ "gdscloud_list_streams",(DL_FUNC) &gdscloud_list_streams, 0 },
	{ NULL, NULL, 0 }
};


// defined in R_GDS2.h (included via R_gdscloud.c)
extern void Init_GDS_Routines(void);


// the thread of R, where the package is loaded
#ifdef _WIN32
static DWORD r_thread;
#else
static pthread_t r_thread;
#endif

static void check_interrupt_fn(void *dummy)
{
	(void)dummy;
	R_CheckUserInterrupt();
}

/// 1 if an interrupt is pending. R_CheckUserInterrupt() would longjmp to
/// the top level, through the C++ frames of gdsfmt; running it under
/// R_ToplevelExec() confines the jump so the transfer can be aborted and
/// unwound through the normal error path. No R function can be called in the
/// other threads, which only look at the flag set by the signal handler, as
/// the thread of R may be waiting for them.
static int r_pending_interrupt(void)
{
#ifdef _WIN32
	const int is_r = (GetCurrentThreadId() == r_thread);
#else
	const int is_r = pthread_equal(pthread_self(), r_thread);
#endif
	if (!is_r) return *(volatile int *)&R_interrupts_pending ? 2 : 0;
	return !R_ToplevelExec(check_interrupt_fn, NULL);
}


void R_init_gdscloud(DllInfo *info)
{
	// register .Call methods
	R_registerRoutines(info, NULL, CallEntries, NULL, NULL);
	R_useDynamicSymbols(info, FALSE);

	// initialize gdsfmt function pointers (required before any GDS_* call)
	Init_GDS_Routines();

	// initialize libcurl (required before any curl_easy_* call)
	curl_global_init(CURL_GLOBAL_ALL);

	// initialize fork tracking (required for mclapply/forked processes)
	cloud_init_fork_tracking();

	// let transfers be interrupted by the user
#ifdef _WIN32
	r_thread = GetCurrentThreadId();
#else
	r_thread = pthread_self();
#endif
	cloud_interrupt_hook = r_pending_interrupt;
}

void R_unload_gdscloud(DllInfo *info)
{
	curl_global_cleanup();
}
