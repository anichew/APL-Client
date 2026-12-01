// SPDX-License-Identifier: GPL-3.0-only
#include "DiscordRPC.h"

#include <QCoreApplication>
#include <QDateTime>
#include <QJsonDocument>
#include <QJsonObject>
#include <QLocalSocket>
#include <QTimer>
#include <QtEndian>
#include <cstring>

namespace {
constexpr auto kClientId = "1577259880069337172";
constexpr auto kLargeImageKey = "cube";
constexpr auto kLargeImageText = "APL Client";
constexpr int kMaxPipeIndex = 9;
constexpr int kReconnectIntervalMs = 15000;
constexpr std::uint32_t kMaxFrameSize = 1024U * 1024U;
}  // namespace

DiscordRPC::DiscordRPC(QObject* parent) : QObject(parent), m_socket(new QLocalSocket(this)), m_reconnectTimer(new QTimer(this))
{
    m_reconnectTimer->setSingleShot(true);
    connect(m_reconnectTimer, &QTimer::timeout, this, &DiscordRPC::tryConnect);

    connect(m_socket, &QLocalSocket::connected, this, &DiscordRPC::onConnected);
    connect(m_socket, &QLocalSocket::disconnected, this, &DiscordRPC::onDisconnected);
    connect(m_socket, &QLocalSocket::readyRead, this, &DiscordRPC::onReadyRead);
    connect(m_socket, &QLocalSocket::errorOccurred, this, [this](QLocalSocket::LocalSocketError) { onError(); });

    QTimer::singleShot(0, this, &DiscordRPC::tryConnect);
}

DiscordRPC::~DiscordRPC()
{
    shutdown();
}

void DiscordRPC::setMenuStatus()
{
    m_details = QStringLiteral("In menu");
    m_state = QStringLiteral("Selecting instance");
    m_startTimestamp = 0;
    m_hasActivity = true;
    sendActivity();
}

void DiscordRPC::setPlayingStatus(const QString& instanceName, const QString& mcVersion)
{
    m_details = QStringLiteral("Playing %1").arg(instanceName);
    m_state = mcVersion.isEmpty() ? QStringLiteral("Version unknown") : QStringLiteral("Version %1").arg(mcVersion);
    m_startTimestamp = QDateTime::currentSecsSinceEpoch();
    m_hasActivity = true;
    sendActivity();
}

void DiscordRPC::shutdown()
{
    if (m_shuttingDown) {
        return;
    }
    m_shuttingDown = true;
    m_connecting = false;
    m_reconnectTimer->stop();

    if (m_socket->state() == QLocalSocket::ConnectedState) {
        clearActivity();
        sendFrame(OpCode::Close, QByteArrayLiteral("{}"));
        m_socket->flush();
        m_socket->disconnectFromServer();
    }
    m_socket->close();
    m_ready = false;
    m_readBuffer.clear();
}

void DiscordRPC::tryConnect()
{
    if (m_shuttingDown || m_socket->state() == QLocalSocket::ConnectedState || m_socket->state() == QLocalSocket::ConnectingState) {
        return;
    }
    m_pipeIndex = 0;
    connectNextPipe();
}

void DiscordRPC::connectNextPipe()
{
    if (m_shuttingDown || m_socket->state() == QLocalSocket::ConnectedState) {
        return;
    }
    if (m_socket->state() != QLocalSocket::UnconnectedState) {
        m_socket->abort();
    }

    m_connecting = true;

#ifdef Q_OS_WIN
    const QString pipeName = QStringLiteral("discord-ipc-%1").arg(m_pipeIndex);
#else
    QString runtimeDir = qEnvironmentVariable("XDG_RUNTIME_DIR");
    if (runtimeDir.isEmpty()) {
        runtimeDir = qEnvironmentVariable("TMPDIR");
    }
    if (runtimeDir.isEmpty()) {
        runtimeDir = QStringLiteral("/tmp");
    }
    const QString pipeName = QStringLiteral("%1/discord-ipc-%2").arg(runtimeDir).arg(m_pipeIndex);
#endif

    m_socket->connectToServer(pipeName, QIODevice::ReadWrite);
}

void DiscordRPC::scheduleReconnect()
{
    if (!m_shuttingDown && !m_reconnectTimer->isActive()) {
        m_reconnectTimer->start(kReconnectIntervalMs);
    }
}

void DiscordRPC::onConnected()
{
    m_connecting = false;
    m_ready = false;
    m_readBuffer.clear();
    m_reconnectTimer->stop();
    sendHandshake();
}

void DiscordRPC::onDisconnected()
{
    m_connecting = false;
    m_ready = false;
    m_readBuffer.clear();
    scheduleReconnect();
}

void DiscordRPC::onError()
{
    if (m_shuttingDown) {
        return;
    }
    m_ready = false;
    m_readBuffer.clear();

    if (m_connecting && m_pipeIndex < kMaxPipeIndex) {
        ++m_pipeIndex;
        QTimer::singleShot(0, this, &DiscordRPC::connectNextPipe);
        return;
    }

    m_connecting = false;
    scheduleReconnect();
}

void DiscordRPC::onReadyRead()
{
    m_readBuffer.append(m_socket->readAll());

    while (m_readBuffer.size() >= 8) {
        std::uint32_t opRaw = 0;
        std::uint32_t lenRaw = 0;
        std::memcpy(&opRaw, m_readBuffer.constData(), sizeof(opRaw));
        std::memcpy(&lenRaw, m_readBuffer.constData() + sizeof(opRaw), sizeof(lenRaw));

        const std::uint32_t op = qFromLittleEndian(opRaw);
        const std::uint32_t payloadLen = qFromLittleEndian(lenRaw);
        if (payloadLen > kMaxFrameSize) {
            m_socket->abort();
            return;
        }
        if (m_readBuffer.size() < 8 + static_cast<qsizetype>(payloadLen)) {
            break;
        }

        const QByteArray payload = m_readBuffer.mid(8, static_cast<qsizetype>(payloadLen));
        m_readBuffer.remove(0, 8 + static_cast<qsizetype>(payloadLen));

        switch (static_cast<OpCode>(op)) {
            case OpCode::Frame: {
                const QJsonDocument doc = QJsonDocument::fromJson(payload);
                if (doc.isObject()) {
                    const QJsonObject obj = doc.object();
                    if (!m_ready && obj.value(QStringLiteral("evt")).toString() == QStringLiteral("READY")) {
                        m_ready = true;
                        if (m_hasActivity) {
                            sendActivity();
                        }
                    }
                }
                break;
            }
            case OpCode::Ping:
                sendFrame(OpCode::Pong, payload);
                break;
            case OpCode::Close:
                m_socket->close();
                return;
            case OpCode::Handshake:
            case OpCode::Pong:
                break;
        }
    }
}

void DiscordRPC::sendFrame(OpCode opcode, const QByteArray& payload)
{
    if (m_socket->state() != QLocalSocket::ConnectedState) {
        return;
    }

    QByteArray packet;
    packet.resize(8 + payload.size());

    const auto op = qToLittleEndian(static_cast<std::uint32_t>(opcode));
    const auto len = qToLittleEndian(static_cast<std::uint32_t>(payload.size()));
    std::memcpy(packet.data(), &op, sizeof(op));
    std::memcpy(packet.data() + sizeof(op), &len, sizeof(len));
    if (!payload.isEmpty()) {
        std::memcpy(packet.data() + 8, payload.constData(), static_cast<size_t>(payload.size()));
    }

    m_socket->write(packet);
}

void DiscordRPC::sendHandshake()
{
    const QJsonObject payload{
        { QStringLiteral("v"), 1 },
        { QStringLiteral("client_id"), QString::fromLatin1(kClientId) },
    };
    sendFrame(OpCode::Handshake, QJsonDocument(payload).toJson(QJsonDocument::Compact));
}

void DiscordRPC::sendActivity()
{
    if (!m_ready || !m_hasActivity || m_socket->state() != QLocalSocket::ConnectedState) {
        return;
    }

    const QJsonObject assets{
        { QStringLiteral("large_image"), QString::fromLatin1(kLargeImageKey) },
        { QStringLiteral("large_text"), QString::fromLatin1(kLargeImageText) },
    };

    QJsonObject activity{
        { QStringLiteral("details"), m_details },
        { QStringLiteral("state"), m_state },
        { QStringLiteral("assets"), assets },
    };

    if (m_startTimestamp > 0) {
        activity.insert(QStringLiteral("timestamps"), QJsonObject{ { QStringLiteral("start"), m_startTimestamp } });
    }

    const QJsonObject args{
        { QStringLiteral("pid"), static_cast<qint64>(QCoreApplication::applicationPid()) },
        { QStringLiteral("activity"), activity },
    };

    const QJsonObject root{
        { QStringLiteral("cmd"), QStringLiteral("SET_ACTIVITY") },
        { QStringLiteral("args"), args },
        { QStringLiteral("nonce"), QString::number(++m_nonce) },
    };

    sendFrame(OpCode::Frame, QJsonDocument(root).toJson(QJsonDocument::Compact));
}

void DiscordRPC::clearActivity()
{
    if (!m_ready || m_socket->state() != QLocalSocket::ConnectedState) {
        return;
    }

    const QJsonObject args{
        { QStringLiteral("pid"), static_cast<qint64>(QCoreApplication::applicationPid()) },
    };

    const QJsonObject root{
        { QStringLiteral("cmd"), QStringLiteral("SET_ACTIVITY") },
        { QStringLiteral("args"), args },
        { QStringLiteral("nonce"), QString::number(++m_nonce) },
    };

    sendFrame(OpCode::Frame, QJsonDocument(root).toJson(QJsonDocument::Compact));
}
