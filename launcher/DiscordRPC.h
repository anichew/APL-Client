// SPDX-License-Identifier: GPL-3.0-only
#pragma once

#include <QByteArray>
#include <QObject>
#include <QString>
#include <cstdint>

class QLocalSocket;
class QTimer;

class DiscordRPC : public QObject {
    Q_OBJECT
   public:
    explicit DiscordRPC(QObject* parent = nullptr);
    ~DiscordRPC() override;

    void setMenuStatus();
    void setPlayingStatus(const QString& instanceName, const QString& mcVersion);
    void shutdown();

   private slots:
    void tryConnect();
    void onConnected();
    void onDisconnected();
    void onReadyRead();
    void onError();

   private:
    enum class OpCode : std::uint32_t {
        Handshake = 0,
        Frame = 1,
        Close = 2,
        Ping = 3,
        Pong = 4,
    };

    void connectNextPipe();
    void scheduleReconnect();
    void sendFrame(OpCode opcode, const QByteArray& payload);
    void sendHandshake();
    void sendActivity();
    void clearActivity();

    QLocalSocket* m_socket = nullptr;
    QTimer* m_reconnectTimer = nullptr;
    QByteArray m_readBuffer;
    int m_pipeIndex = 0;
    bool m_connecting = false;
    bool m_ready = false;
    bool m_shuttingDown = false;
    std::uint64_t m_nonce = 0;

    QString m_details;
    QString m_state;
    qint64 m_startTimestamp = 0;
    bool m_hasActivity = false;
};
