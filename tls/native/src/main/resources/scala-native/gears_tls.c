// gears' TLS on Scala Native: OpenSSL, driven through memory. Scala binds to the functions here and to nothing of
// OpenSSL's own: this file is compiled where the program is linked, against the headers that are installed there, so
// which OpenSSL it is, and what that one has, is settled by the preprocessor on that machine.
//
// A connection never touches a socket. What arrived from the peer is given to it (`gears_tls_feed`), what it has for
// the peer is taken from it (`gears_tls_take`), and a call that can't go on without more from the peer says so
// (`GEARS_TLS_WANTS_INPUT`) and is made again once more has been given.
#include <openssl/opensslv.h>

#if defined(LIBRESSL_VERSION_NUMBER) || defined(OPENSSL_IS_BORINGSSL) || defined(OPENSSL_IS_AWSLC)
#error "gears-tls is built against OpenSSL itself, 3 or 4: these headers are of another library's."
#endif
#if OPENSSL_VERSION_NUMBER < 0x30000000L
#error "gears-tls is built against OpenSSL 3 or 4: these headers are of an older one."
#endif
// The two it is tested against. A later one may well do, and is to be tested before it is said to.
#if OPENSSL_VERSION_MAJOR > 4
#error "gears-tls is built against OpenSSL 3 or 4: these headers are of a later one, which it has not been tested with."
#endif
// A build that means one of the two says which (`tlsNativeOpenssl` in the build), and is not given the other.
#if defined(GEARS_TLS_OPENSSL_MAJOR) && OPENSSL_VERSION_MAJOR != GEARS_TLS_OPENSSL_MAJOR
#error "gears-tls was to be built against another major version of OpenSSL than these headers are of."
#endif

#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <stdlib.h>
#include <string.h>

// What a call that did not finish says. A count, or a 1 for "done", is never negative.
enum {
    GEARS_TLS_FAILED = -1,      // the reason is in the error queue (`gears_tls_error`)
    GEARS_TLS_CLOSED = -2,      // the peer has ended its output, as TLS ends it
    GEARS_TLS_WANTS_INPUT = -3  // nothing more can be done until more of what the peer sent is given
};

// Who a server is to a client that asks for it by one name.
typedef struct {
    char *name;
    X509 *certificate;
    STACK_OF(X509) *chain;
    EVP_PKEY *key;
} gears_tls_named;

typedef struct {
    SSL_CTX *ctx;
    int server;
    unsigned char *protocols; // the protocols to offer or accept, as ALPN writes them: each a length and its name
    unsigned int protocols_size;
    gears_tls_named *named; // who it is by name, where it is another by one
    int named_count;
} gears_tls_context;

static void free_named(gears_tls_named *named) {
    OPENSSL_free(named->name);
    X509_free(named->certificate);
    sk_X509_pop_free(named->chain, X509_free);
    EVP_PKEY_free(named->key);
}

typedef struct {
    SSL *ssl;
    BIO *in;  // what the peer sent, not yet read by the library
    BIO *out; // what the library has for the peer, not yet taken
} gears_tls;

// The OpenSSL these functions were compiled against, and the one the program is running with, each as
// `OPENSSL_VERSION_NUMBER` writes it; and the running one's own description.
unsigned long gears_tls_built_with(void) { return OPENSSL_VERSION_NUMBER; }
unsigned long gears_tls_running_with(void) { return OpenSSL_version_num(); }
const char *gears_tls_library(void) { return OpenSSL_version(OPENSSL_VERSION); }

// The errors queued on this thread, as text in `buf`, oldest first, and the queue emptied. How many bytes.
int gears_tls_error(char *buf, int capacity) {
    unsigned long error;
    size_t used = 0;
    if (capacity <= 0) return 0;
    buf[0] = 0;
    while ((error = ERR_get_error()) != 0) {
        if (used + 2 >= (size_t)capacity) continue; // no room: still emptied
        if (used > 0) { buf[used++] = ';'; buf[used++] = ' '; }
        ERR_error_string_n(error, buf + used, (size_t)capacity - used);
        used = strlen(buf);
    }
    return (int)used;
}

static int outcome(gears_tls *tls, int result) {
    switch (SSL_get_error(tls->ssl, result)) {
        case SSL_ERROR_WANT_READ: return GEARS_TLS_WANTS_INPUT;
        case SSL_ERROR_ZERO_RETURN: return GEARS_TLS_CLOSED;
        default: return GEARS_TLS_FAILED;
    }
}

// Contexts: what connections of one kind share.

// A context for clients, which verify their servers, or for servers. NULL if it can't be made.
gears_tls_context *gears_tls_context_new(int server) {
    gears_tls_context *context = calloc(1, sizeof *context);
    if (context == NULL) return NULL;
    context->server = server;
    context->ctx = SSL_CTX_new(server ? TLS_server_method() : TLS_client_method());
    if (context->ctx == NULL) { free(context); return NULL; }
    SSL_CTX_set_min_proto_version(context->ctx, TLS1_2_VERSION);
    // No renegotiation: a write then never waits for the peer, and each direction is its own.
    SSL_CTX_set_options(context->ctx, SSL_OP_NO_RENEGOTIATION | SSL_OP_NO_COMPRESSION);
    if (!server) SSL_CTX_set_verify(context->ctx, SSL_VERIFY_PEER, NULL);
    return context;
}

void gears_tls_context_free(gears_tls_context *context) {
    if (context == NULL) return;
    SSL_CTX_free(context->ctx);
    free(context->protocols);
    for (int i = 0; i < context->named_count; i++) free_named(&context->named[i]);
    free(context->named);
    free(context);
}

// Trusts what the library trusts by default: the file and directory it was built to look in, or those the
// environment names (`SSL_CERT_FILE`, `SSL_CERT_DIR`). 1, or a failure.
int gears_tls_context_trust_default(gears_tls_context *context) {
    ERR_clear_error();
    return SSL_CTX_set_default_verify_paths(context->ctx) == 1 ? 1 : GEARS_TLS_FAILED;
}

// Trusts the certificates in PEM text. How many there were, or a failure: text with none in it is one.
int gears_tls_context_trust_pem(gears_tls_context *context, const char *pem, int size) {
    ERR_clear_error();
    BIO *bio = BIO_new_mem_buf(pem, size);
    if (bio == NULL) return GEARS_TLS_FAILED;
    X509_STORE *store = SSL_CTX_get_cert_store(context->ctx);
    int count = 0, failed = 0;
    X509 *certificate;
    while (!failed && (certificate = PEM_read_bio_X509(bio, NULL, NULL, NULL)) != NULL) {
        if (X509_STORE_add_cert(store, certificate) == 1) count++; else failed = 1;
        X509_free(certificate);
    }
    BIO_free(bio);
    if (failed || count == 0) return GEARS_TLS_FAILED;
    ERR_clear_error(); // the read that found no more certificates
    return count;
}

// A certificate with the chain to it, and the key of it, read from PEM text: the first certificate is the one, the
// rest what leads from it to a root. 1, with the three to be freed by the caller, or 0.
static int read_identity(const char *chain, int chain_size, const char *key, int key_size, X509 **certificate,
                         STACK_OF(X509) **rest, EVP_PKEY **pkey) {
    *certificate = NULL;
    *pkey = NULL;
    *rest = sk_X509_new_null();
    BIO *bio = BIO_new_mem_buf(chain, chain_size);
    if (*rest == NULL || bio == NULL) goto failed;
    X509 *read;
    while ((read = PEM_read_bio_X509(bio, NULL, NULL, NULL)) != NULL) {
        if (*certificate == NULL) *certificate = read;
        else if (sk_X509_push(*rest, read) == 0) { X509_free(read); goto failed; }
    }
    BIO_free(bio);
    bio = NULL;
    if (*certificate == NULL) goto failed;
    ERR_clear_error(); // the read that found no more certificates

    bio = BIO_new_mem_buf(key, key_size);
    if (bio == NULL) goto failed;
    *pkey = PEM_read_bio_PrivateKey(bio, NULL, NULL, NULL);
    BIO_free(bio);
    bio = NULL;
    if (*pkey == NULL) goto failed;
    return 1;
failed:
    if (bio != NULL) BIO_free(bio);
    X509_free(*certificate);
    sk_X509_pop_free(*rest, X509_free);
    *certificate = NULL;
    *rest = NULL;
    return 0;
}

// Gives a context its certificate, with the chain to it, and the key of it, each PEM text: who a server is, and what
// a client gives a server that asks for a certificate. 1, or a failure: a key that is not the certificate's is one.
int gears_tls_context_identity(gears_tls_context *context, const char *chain, int chain_size, const char *key,
                               int key_size) {
    ERR_clear_error();
    X509 *certificate;
    STACK_OF(X509) *rest;
    EVP_PKEY *pkey;
    if (!read_identity(chain, chain_size, key, key_size, &certificate, &rest, &pkey)) return GEARS_TLS_FAILED;
    int ok = SSL_CTX_use_cert_and_key(context->ctx, certificate, pkey, rest, 1) == 1;
    X509_free(certificate);
    sk_X509_pop_free(rest, X509_free);
    EVP_PKEY_free(pkey);
    return ok ? 1 : GEARS_TLS_FAILED;
}

// A server's choice of who it is, as a handshake comes to it: what was given for the name the client asks for, if
// anything was, and else the context's own. 1, or 0 to fail the handshake.
static int choose_identity(SSL *ssl, void *arg) {
    gears_tls_context *context = arg;
    const char *asked = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
    if (asked == NULL) return 1;
    for (int i = 0; i < context->named_count; i++) {
        gears_tls_named *named = &context->named[i];
        if (OPENSSL_strcasecmp(asked, named->name) == 0)
            return SSL_use_cert_and_key(ssl, named->certificate, named->key, named->chain, 1) == 1;
    }
    return 1;
}

// Gives a server another certificate and key, as `gears_tls_context_identity` takes them, to be who it is to a client
// that asks for the server `name`. 1, or a failure.
int gears_tls_context_identity_for(gears_tls_context *context, const char *name, const char *chain, int chain_size,
                                   const char *key, int key_size) {
    ERR_clear_error();
    gears_tls_named named = {0};
    if (!read_identity(chain, chain_size, key, key_size, &named.certificate, &named.chain, &named.key))
        return GEARS_TLS_FAILED;
    named.name = OPENSSL_strdup(name);
    gears_tls_named *grown = NULL;
    // A key that is not the certificate's is found here, and not as the first client asks.
    if (named.name != NULL && X509_check_private_key(named.certificate, named.key) == 1)
        grown = realloc(context->named, (size_t)(context->named_count + 1) * sizeof *grown);
    if (grown == NULL) {
        free_named(&named);
        return GEARS_TLS_FAILED;
    }
    context->named = grown;
    context->named[context->named_count++] = named;
    SSL_CTX_set_cert_cb(context->ctx, choose_identity, context);
    return 1;
}

// Has a context speak TLS 1.2 and nothing later: for the tests of what differs there. 1, or a failure.
int gears_tls_context_older_only(gears_tls_context *context) {
    ERR_clear_error();
    return SSL_CTX_set_max_proto_version(context->ctx, TLS1_2_VERSION) == 1 ? 1 : GEARS_TLS_FAILED;
}

// Has a server ask each client for a certificate, and refuse one that gives none, or one the context does not trust.
// 1, or a failure.
int gears_tls_context_require_peer(gears_tls_context *context) {
    ERR_clear_error();
    SSL_CTX_set_verify(context->ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
    // A server that verifies its clients is to name itself, or the library refuses a client that resumes a session.
    static const unsigned char name[] = "gears-tls";
    return SSL_CTX_set_session_id_context(context->ctx, name, sizeof name - 1) == 1 ? 1 : GEARS_TLS_FAILED;
}

// A server's choice among what a client offers: the first of its own, in its order, that the client offers too. A
// client that offers none of them is refused, as the protocol has it.
static int select_protocol(SSL *ssl, const unsigned char **out, unsigned char *out_size, const unsigned char *in,
                           unsigned int in_size, void *arg) {
    gears_tls_context *context = arg;
    (void)ssl;
    if (SSL_select_next_proto((unsigned char **)out, out_size, context->protocols, context->protocols_size, in,
                              in_size) != OPENSSL_NPN_NEGOTIATED)
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    return SSL_TLSEXT_ERR_OK;
}

// Sets the application protocols a client offers, or a server accepts, in order of preference, as ALPN writes them:
// each a byte of length and then its name. 1, or a failure.
int gears_tls_context_protocols(gears_tls_context *context, const unsigned char *protocols, int size) {
    ERR_clear_error();
    unsigned char *copy = malloc((size_t)size);
    if (copy == NULL) return GEARS_TLS_FAILED;
    memcpy(copy, protocols, (size_t)size);
    free(context->protocols);
    context->protocols = copy;
    context->protocols_size = (unsigned int)size;
    if (context->server) {
        SSL_CTX_set_alpn_select_cb(context->ctx, select_protocol, context);
        return 1;
    }
    // This one call of the library's returns 0 when it succeeds.
    return SSL_CTX_set_alpn_protos(context->ctx, copy, (unsigned int)size) == 0 ? 1 : GEARS_TLS_FAILED;
}

// Connections.

// A connection of `context`'s kind. A client's is to the server `name`: the name it asks for and checks the
// certificate against, or the address it checks it against if `name` is one. NULL if it can't be made.
gears_tls *gears_tls_new(gears_tls_context *context, const char *name) {
    ERR_clear_error();
    gears_tls *tls = calloc(1, sizeof *tls);
    if (tls == NULL) return NULL;
    tls->ssl = SSL_new(context->ctx);
    tls->in = BIO_new(BIO_s_mem());
    tls->out = BIO_new(BIO_s_mem());
    if (tls->ssl == NULL || tls->in == NULL || tls->out == NULL) goto failed;
    // Empty is "nothing yet", not the end.
    BIO_set_mem_eof_return(tls->in, -1);
    BIO_set_mem_eof_return(tls->out, -1);
    if (context->server) SSL_set_accept_state(tls->ssl);
    else {
        SSL_set_connect_state(tls->ssl);
        if (name == NULL) goto failed; // a client that checks its server against nothing is not made
        if (X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(tls->ssl), name) == 1) {
            // An address: checked against the certificate's addresses, and not asked for by name.
        } else {
            ERR_clear_error();
            if (SSL_set1_host(tls->ssl, name) != 1) goto failed;
            if (SSL_set_tlsext_host_name(tls->ssl, name) != 1) goto failed;
        }
    }
    SSL_set_bio(tls->ssl, tls->in, tls->out); // the connection's from here: freed with it
    return tls;
failed:
    if (tls->ssl != NULL) SSL_free(tls->ssl);
    if (tls->in != NULL) BIO_free(tls->in);
    if (tls->out != NULL) BIO_free(tls->out);
    free(tls);
    return NULL;
}

void gears_tls_free(gears_tls *tls) {
    if (tls == NULL) return;
    SSL_free(tls->ssl); // and its two buffers
    free(tls);
}

// Gives the connection what the peer sent. How many bytes it took, which is all of them, or a failure.
int gears_tls_feed(gears_tls *tls, const unsigned char *bytes, int size) {
    ERR_clear_error();
    int written = BIO_write(tls->in, bytes, size);
    return written == size ? written : GEARS_TLS_FAILED;
}

// How many bytes the connection has for the peer.
int gears_tls_pending(gears_tls *tls) { return (int)BIO_ctrl_pending(tls->out); }

// Takes up to `capacity` bytes of what the connection has for the peer. How many: none if it has none.
int gears_tls_take(gears_tls *tls, unsigned char *bytes, int capacity) {
    int taken = BIO_read(tls->out, bytes, capacity);
    return taken > 0 ? taken : 0;
}

// One step of the handshake. 1 once it is done, or what kept it from being.
int gears_tls_handshake(gears_tls *tls) {
    ERR_clear_error();
    int result = SSL_do_handshake(tls->ssl);
    return result == 1 ? 1 : outcome(tls, result);
}

// Why the peer's certificate was not accepted, as text in `buf`: how many bytes, none if it was.
int gears_tls_verification(gears_tls *tls, char *buf, int capacity) {
    long result = SSL_get_verify_result(tls->ssl);
    if (result == X509_V_OK || capacity <= 0) return 0;
    const char *text = X509_verify_cert_error_string(result);
    size_t size = strlen(text);
    if (size >= (size_t)capacity) size = (size_t)capacity - 1;
    memcpy(buf, text, size);
    buf[size] = 0;
    return (int)size;
}

// Reads what the peer sent the application, up to `capacity` bytes. How many, or what kept it from reading any.
int gears_tls_read(gears_tls *tls, unsigned char *bytes, int capacity) {
    ERR_clear_error();
    int result = SSL_read(tls->ssl, bytes, capacity);
    return result > 0 ? result : outcome(tls, result);
}

// Writes the application's bytes for the peer, all of them. How many, or what kept it from writing.
int gears_tls_write(gears_tls *tls, const unsigned char *bytes, int size) {
    ERR_clear_error();
    int result = SSL_write(tls->ssl, bytes, size);
    return result > 0 ? result : outcome(tls, result);
}

// Ends the output, as TLS ends it. 1 if the peer has ended its own too, 0 if only this end has, or a failure.
int gears_tls_end(gears_tls *tls) {
    ERR_clear_error();
    int result = SSL_shutdown(tls->ssl);
    if (result >= 0) return result;
    // Its own notice is sent, and the peer's has not come: the same as a 0, for an end that does not wait for it.
    return SSL_get_error(tls->ssl, result) == SSL_ERROR_WANT_READ ? 0 : GEARS_TLS_FAILED;
}

// The application protocol the two ends agreed on, as text in `buf`: how many bytes, none if they agreed on none.
int gears_tls_protocol(gears_tls *tls, char *buf, int capacity) {
    const unsigned char *protocol = NULL;
    unsigned int size = 0;
    SSL_get0_alpn_selected(tls->ssl, &protocol, &size);
    if (protocol == NULL || capacity <= 0) return 0;
    if (size >= (unsigned int)capacity) size = (unsigned int)capacity - 1;
    memcpy(buf, protocol, size);
    buf[size] = 0;
    return (int)size;
}

// The version of TLS the connection speaks, and the cipher suite it uses, as the library names them.
const char *gears_tls_version(gears_tls *tls) { return SSL_get_version(tls->ssl); }
const char *gears_tls_cipher(gears_tls *tls) { return SSL_get_cipher_name(tls->ssl); }

// The peer's own certificate, encoded (DER), into `buf`: how long it is, which is all that is done where `capacity`
// is less, and 0 where the peer gave none.
int gears_tls_peer_certificate(gears_tls *tls, unsigned char *buf, int capacity) {
    X509 *certificate = SSL_get1_peer_certificate(tls->ssl);
    if (certificate == NULL) return 0;
    int size = i2d_X509(certificate, NULL);
    if (size > 0 && buf != NULL && size <= capacity) {
        unsigned char *at = buf;
        size = i2d_X509(certificate, &at);
    }
    X509_free(certificate);
    return size < 0 ? 0 : size;
}
