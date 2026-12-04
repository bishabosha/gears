package gears.async.tls

/** Certificates and a key made for the tests, and of no use elsewhere. */
object TlsFixtures:

  /** A certificate of `localhost`, signed by itself, and its key: made for these tests, and of no use elsewhere. */
  val localhost = Identity(
    """
      |-----BEGIN CERTIFICATE-----
      |MIIBnDCCAUGgAwIBAgIURHCMScqglXaH1D5ABlfwSRURgcAwCgYIKoZIzj0EAwIw
      |FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIwNDE0MTE0OFoYDzIxMjYxMTEw
      |MTQxMTQ4WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
      |PQMBBwNCAARZUeMEAvxnDzEKN0uQyerT4hiobcfia4N8tLd9s0mmHkYHbgxU0aIA
      |riWsJMRVuIgbMQ8gYvpm7TX/mib1bSrGo28wbTAdBgNVHQ4EFgQUA2s0407Q7bpQ
      |VdyIvSzFTa9aXi4wHwYDVR0jBBgwFoAUA2s0407Q7bpQVdyIvSzFTa9aXi4wDwYD
      |VR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwCgYIKoZI
      |zj0EAwIDSQAwRgIhAOHz0oBngP21mUJbvLc6xPdXLSTLJb7+lzNYAmY3cDnTAiEA
      |uhk2vnknQvI2UtIAj1IxvisYgs+Q17Fbuytpuv/Qp1M=
      |-----END CERTIFICATE-----
      |""".stripMargin,
    """
      |-----BEGIN PRIVATE KEY-----
      |MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgkaZTU6+iBvD2vY6b
      |7/3MXk0JE68++07xruRzvKGGiZihRANCAARZUeMEAvxnDzEKN0uQyerT4hiobcfi
      |a4N8tLd9s0mmHkYHbgxU0aIAriWsJMRVuIgbMQ8gYvpm7TX/mib1bSrG
      |-----END PRIVATE KEY-----
      |""".stripMargin
  )

  /** Another certificate, of another name and another key, which `localhost`'s is not signed by. */
  val otherCertificate =
    """
      |-----BEGIN CERTIFICATE-----
      |MIIBmDCCAT6gAwIBAgIUGYb6bg+YmD/NpZrMeSW+yP7N584wCgYIKoZIzj0EAwIw
      |FTETMBEGA1UEAwwKb3RoZXIudGVzdDAgFw0yNjEyMDQxNDExNDhaGA8yMTI2MTEx
      |MDE0MTE0OFowFTETMBEGA1UEAwwKb3RoZXIudGVzdDBZMBMGByqGSM49AgEGCCqG
      |SM49AwEHA0IABGLDOmv2Tpvq4RGVsMfJl4YYqi6aq2MWuJLhmLbX2ER+ZMBCMO3D
      |TELyNHtzY4g5c8QP6hr0RmIxr4NaWACbBOKjajBoMB0GA1UdDgQWBBTne/KFfUP9
      |xj2dtA6QMcGRjzRyezAfBgNVHSMEGDAWgBTne/KFfUP9xj2dtA6QMcGRjzRyezAP
      |BgNVHRMBAf8EBTADAQH/MBUGA1UdEQQOMAyCCm90aGVyLnRlc3QwCgYIKoZIzj0E
      |AwIDSAAwRQIhALQ1lPIo8tR+gyWwbeaEBKopxTp/jXHAFbTQ9LnHrso/AiBFyLxJ
      |I97U+lf41QtnC4bXWQH4FFqIagAWaatB2wEYxg==
      |-----END CERTIFICATE-----
      |""".stripMargin

  val trusting = Trust.Certificates(localhost.certificateChain)
