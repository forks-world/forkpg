# contrib/pagestore/Makefile

MODULE_big = pagestore
EXTENSION = pagestore
DATA = pagestore--1.0.sql pagestore--1.0--1.1.sql pagestore--1.1.sql \
	pagestore--1.1--1.2.sql pagestore--1.2.sql \
	pagestore--1.2--1.3.sql pagestore--1.3.sql \
	pagestore--1.3--1.4.sql pagestore--1.4.sql \
	pagestore--1.4--1.5.sql pagestore--1.5.sql \
	pagestore--1.5--1.6.sql pagestore--1.6.sql \
	pagestore--1.6--1.7.sql pagestore--1.7--1.8.sql pagestore--1.8--1.9.sql pagestore--1.9--1.10.sql \
	pagestore--1.10--1.11.sql pagestore--1.11--1.12.sql pagestore--1.12--1.13.sql \
	pagestore--1.13--1.14.sql
OBJS = \
	$(WIN32RES) \
	backend_localsvc.o \
	backend_passthrough.o \
	cpgd_client.o \
	cpgd_wire.o \
	pagestore.o \
	pagestore_control.o \
	pagestore_fault.o \
	pagestore_relsize_cache.o \
	pagestore_slru.o \
	walredo_client.o
PGFILEDESC = "pagestore - pluggable storage backend smgr shim"

# NB: the external cpgd storage daemon and CLI tools live in forks-world/cpgd.
# PostgreSQL-side tools (pagestore_walrestore, pagestore_control_restore) and
# scripts are built/installed via meson (see meson.build).

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pagestore
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
