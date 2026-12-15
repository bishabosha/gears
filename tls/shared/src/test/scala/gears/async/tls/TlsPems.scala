package gears.async.tls

/** Certificates and a key made for the tests, and of no use elsewhere. */
object TlsPems:

  /** A certificate of `localhost`, signed by itself, and its key: made for these tests, and of no use elsewhere. */
  val (localhostCertificate, localhostKey) = (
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

  /** Another certificate, of another name, `other.test`, which `localhost`'s is not signed by, and its key. */
  val (otherCertificate, otherKey) = (
    """
      |-----BEGIN CERTIFICATE-----
      |MIIBdzCCAR2gAwIBAgIUFxSg1eGM685aBMKS0t0XY9HsQyswCgYIKoZIzj0EAwIw
      |FTETMBEGA1UEAwwKb3RoZXIudGVzdDAgFw0yNjEyMDgyMDI1MTVaGA8yMTI2MTEx
      |NDIwMjUxNVowFTETMBEGA1UEAwwKb3RoZXIudGVzdDBZMBMGByqGSM49AgEGCCqG
      |SM49AwEHA0IABCoLjnC4dWVhNmx0Pp/8i4wFyC5HisMWFjQQAhu8/mCqrfZZ8+z1
      |+t4bVoBkYXkjVdu5nmEvL7NCvHptrrHcnWCjSTBHMB0GA1UdDgQWBBRTPPYk+Wsy
      |RVdPRBtGHsLIGce90TAVBgNVHREEDjAMggpvdGhlci50ZXN0MA8GA1UdEwEB/wQF
      |MAMBAf8wCgYIKoZIzj0EAwIDSAAwRQIhAORUve7rV9JF4Lmyo+AjF+or4kTVCRVu
      |xRQvAjTnY/CpAiAMFAX46MSTBSnuwyDGrXORf32VWtmB/OcwDGvqtVzMag==
      |-----END CERTIFICATE-----
      |""".stripMargin,
    """
      |-----BEGIN PRIVATE KEY-----
      |MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg+gszuGHCda12sGQx
      |pwr4Jrj6Rek+soymCtkj2Zbif1ChRANCAAQqC45wuHVlYTZsdD6f/IuMBcguR4rD
      |FhY0EAIbvP5gqq32WfPs9freG1aAZGF5I1XbuZ5hLy+zQrx6ba6x3J1g
      |-----END PRIVATE KEY-----
      |""".stripMargin
  )
