CREATE DATABASE IF NOT EXISTS xiaozhi
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_unicode_ci;

USE xiaozhi;

CREATE TABLE IF NOT EXISTS xz_agent (
    id            BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键 ID',
    name          VARCHAR(64)  NOT NULL COMMENT '智能体名称',
    description   VARCHAR(255) NOT NULL DEFAULT '' COMMENT '简介描述',
    system_prompt TEXT         NOT NULL COMMENT '系统人设提示词',
    llm_model     VARCHAR(64)  NOT NULL COMMENT '默认大模型名称',
    tts_voice     VARCHAR(64)  NOT NULL COMMENT '默认 TTS 音色',
    asr_model     VARCHAR(64)  NOT NULL COMMENT '默认 ASR 模型',
    enabled       TINYINT(1)   NOT NULL DEFAULT 1 COMMENT '是否启用 (1启用/0禁用)',
    created_at    DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    updated_at    DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_agent_name (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='小智智能体角色配置表';

CREATE TABLE IF NOT EXISTS xz_device (
    id               BIGINT      NOT NULL AUTO_INCREMENT COMMENT '主键 ID',
    device_name      VARCHAR(64) NOT NULL COMMENT '设备名称',
    mac_address      VARCHAR(64) NOT NULL COMMENT '设备 MAC 地址',
    board_type       VARCHAR(64) NOT NULL DEFAULT 'esp32-s3' COMMENT '硬件主板型号',
    firmware_version VARCHAR(32) NOT NULL DEFAULT '1.0.0' COMMENT '当前固件版本',
    agent_id         BIGINT      NULL COMMENT '绑定的智能体 ID',
    status           VARCHAR(16) NOT NULL DEFAULT 'INACTIVE' COMMENT '设备状态 (INACTIVE/ONLINE/OFFLINE/DISABLED)',
    last_seen_at     DATETIME(3) NULL COMMENT '最近心跳时间',
    created_at       DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    updated_at       DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_device_mac (mac_address),
    KEY idx_device_agent (agent_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='小智硬件设备表';

CREATE TABLE IF NOT EXISTS xz_chat_session (
    id          BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键 ID',
    session_key VARCHAR(64)  NOT NULL COMMENT '会话唯一标识',
    device_id   BIGINT       NOT NULL COMMENT '设备 ID',
    agent_id    BIGINT       NULL COMMENT '智能体 ID',
    title       VARCHAR(128) NOT NULL DEFAULT '新对话' COMMENT '会话标题',
    created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    updated_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_session_key (session_key),
    KEY idx_session_device (device_id),
    KEY idx_session_agent (agent_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='小智对话会话表';

CREATE TABLE IF NOT EXISTS xz_chat_message (
    id         BIGINT      NOT NULL AUTO_INCREMENT COMMENT '主键 ID',
    session_id BIGINT      NOT NULL COMMENT '会话 ID',
    role       VARCHAR(16) NOT NULL COMMENT '消息角色 (SYSTEM/USER/ASSISTANT)',
    content    TEXT        NOT NULL COMMENT '消息文本内容',
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (id),
    KEY idx_message_session (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='小智对话消息表';
