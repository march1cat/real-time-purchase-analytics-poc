package ind.poc.demo.configuration;

import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManager;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.core5.function.Factory;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.nio.ssl.TlsStrategy;
import org.apache.hc.core5.reactor.ssl.TlsDetails;
import org.apache.hc.core5.ssl.SSLContextBuilder;
import org.opensearch.client.json.jackson.JacksonJsonpMapper;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.transport.OpenSearchTransport;
import org.opensearch.client.transport.httpclient5.ApacheHttpClient5TransportBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import java.net.URI;

@Configuration
public class OpenSearchConfiguration {

    @Value("${opensearch.uris}")
    private String uris;

    @Value("${opensearch.username}")
    private String username;

    @Value("${opensearch.password}")
    private String password;

    @Bean
    public OpenSearchClient openSearchClient() {
        // 1. 解析傳入的 URI 設定，生成 HttpClient 5 的 HttpHost
        URI uri = URI.create(uris);
        HttpHost host = new HttpHost(uri.getScheme(), uri.getHost(), uri.getPort());

        // 2. 透過官方標準 builder 初始化
        ApacheHttpClient5TransportBuilder builder = ApacheHttpClient5TransportBuilder.builder(host);

        // 3. 正確設定 JSON Mapper
        builder.setMapper(new JacksonJsonpMapper());

        try {
            // ==================== Option B: 繞過 SSL 憑證驗證邏輯 ====================
            // A. 建立一個信任所有憑證的 SSLContext
            SSLContext sslContext = SSLContextBuilder.create()
                    .loadTrustMaterial(null, (chains, authType) -> true)
                    .build();

            // B. 封裝成 HttpClient 5 的 TlsStrategy (繞過主機名驗證 NoopHostnameVerifier)
            // 完整信任的 TLS 策略
            TlsStrategy tlsStrategy = ClientTlsStrategyBuilder.create()
                    .setSslContext(sslContext)
                    .setHostnameVerifier((hostname, session) -> true) // 徹底放行 Hostname
                    .build();

            // C. 建立專屬的非同步連線管理器，注入剛剛繞過 SSL 的 TlsStrategy
            PoolingAsyncClientConnectionManager connectionManager = PoolingAsyncClientConnectionManagerBuilder.create()
                    .setTlsStrategy(tlsStrategy)
                    .build();

            // ==================== 配置帳號密碼認證 & 注入連線組態 ====================
            builder.setHttpClientConfigCallback(httpClientBuilder -> {
                // 套用自訂的 Connection Manager
                httpClientBuilder.setConnectionManager(connectionManager);

                // 配置帳號密碼認證 (若有設定)
                if (username != null && !username.isEmpty() && password != null && !password.isEmpty()) {
                    final BasicCredentialsProvider credentialsProvider = new BasicCredentialsProvider();
                    credentialsProvider.setCredentials(
                            new AuthScope(host),
                            new UsernamePasswordCredentials(username, password.toCharArray())
                    );
                    httpClientBuilder.setDefaultCredentialsProvider(credentialsProvider);
                }

                return httpClientBuilder;
            });

        } catch (Exception e) {
            throw new RuntimeException("Failed to configure OpenSearch TLS / SSL trust-all strategy", e);
        }

        OpenSearchTransport transport = builder.build();
        return new OpenSearchClient(transport);
    }
}