package io.ledger.notifier;

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Proteção contra SSRF: webhooks não podem apontar para a rede interna (loopback, link-local como o endpoint de
 * metadados da nuvem, faixas privadas, serviços do docker compose). Hosts da allowlist pulam a checagem.
 * Limitação conhecida: a checagem resolve o DNS antes do envio (um DNS rebinding entre os dois não é coberto).
 */
public class UrlGuard {
    private final Set<String> allowedHosts;

    public UrlGuard(Set<String> allowedHosts) {
        this.allowedHosts = allowedHosts.stream().map(h -> h.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
    }

    /** @return o motivo do bloqueio, ou vazio se o destino é permitido */
    public Optional<String> blockedReason(URI uri) {
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            return Optional.of("destino bloqueado: URL sem host");
        }
        if (allowedHosts.contains(host.toLowerCase(Locale.ROOT))) {
            return Optional.empty();
        }
        try {
            for (InetAddress address : InetAddress.getAllByName(host)) {
                if (isInternal(address)) {
                    return Optional.of("destino bloqueado: " + host + " resolve para endereço interno "
                            + address.getHostAddress());
                }
            }
            return Optional.empty();
        } catch (UnknownHostException e) {
            return Optional.of("destino bloqueado: host não resolvido " + host);
        }
    }

    private static boolean isInternal(InetAddress a) {
        byte[] b = a.getAddress();
        boolean uniqueLocalV6 = b.length == 16 && (b[0] & 0xfe) == 0xfc;
        return a.isLoopbackAddress() || a.isAnyLocalAddress() || a.isLinkLocalAddress() || a.isSiteLocalAddress()
                || a.isMulticastAddress() || uniqueLocalV6;
    }
}
