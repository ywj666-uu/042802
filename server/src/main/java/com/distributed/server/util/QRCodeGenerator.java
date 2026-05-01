package com.distributed.server.util;

import com.distributed.common.model.RelayToken;
import com.distributed.common.util.IdGenerator;
import com.google.zxing.BarcodeFormat;
import com.google.zxing.EncodeHintType;
import com.google.zxing.WriterException;
import com.google.zxing.client.j2se.MatrixToImageWriter;
import com.google.zxing.common.BitMatrix;
import com.google.zxing.qrcode.QRCodeWriter;
import com.google.zxing.qrcode.decoder.ErrorCorrectionLevel;

import javax.imageio.ImageIO;
import java.awt.*;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

public class QRCodeGenerator {
    
    private static final int DEFAULT_SIZE = 300;
    private static final String DEFAULT_FORMAT = "PNG";
    
    private static final int MARGIN = 1;
    private static final int BORDER_WIDTH = 4;
    private static final int LABEL_HEIGHT = 50;

    public static BufferedImage generateQRCode(String content) throws WriterException {
        return generateQRCode(content, DEFAULT_SIZE, DEFAULT_SIZE);
    }

    public static BufferedImage generateQRCode(String content, int width, int height) throws WriterException {
        QRCodeWriter qrCodeWriter = new QRCodeWriter();
        
        Map<EncodeHintType, Object> hints = new HashMap<>();
        hints.put(EncodeHintType.CHARACTER_SET, "UTF-8");
        hints.put(EncodeHintType.ERROR_CORRECTION, ErrorCorrectionLevel.H);
        hints.put(EncodeHintType.MARGIN, MARGIN);
        
        BitMatrix bitMatrix = qrCodeWriter.encode(
            content, 
            BarcodeFormat.QR_CODE, 
            width, 
            height, 
            hints
        );
        
        return MatrixToImageWriter.toBufferedImage(bitMatrix);
    }

    public static BufferedImage generateQRCodeWithLabel(String content, String label, int size) throws WriterException {
        BufferedImage qrImage = generateQRCode(content, size, size);
        
        int totalHeight = size + LABEL_HEIGHT;
        BufferedImage finalImage = new BufferedImage(size, totalHeight, BufferedImage.TYPE_INT_RGB);
        
        Graphics2D g = finalImage.createGraphics();
        
        g.setColor(Color.WHITE);
        g.fillRect(0, 0, size, totalHeight);
        
        g.drawImage(qrImage, 0, 0, null);
        
        g.setColor(Color.BLACK);
        g.setFont(new Font("SansSerif", Font.BOLD, 14));
        
        FontMetrics metrics = g.getFontMetrics();
        int labelWidth = metrics.stringWidth(label);
        int x = (size - labelWidth) / 2;
        int y = size + 30;
        
        g.drawString(label, x, y);
        
        g.dispose();
        
        return addBorder(finalImage);
    }

    private static BufferedImage addBorder(BufferedImage image) {
        int width = image.getWidth() + 2 * BORDER_WIDTH;
        int height = image.getHeight() + 2 * BORDER_WIDTH;
        
        BufferedImage borderedImage = new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = borderedImage.createGraphics();
        
        g.setColor(Color.WHITE);
        g.fillRect(0, 0, width, height);
        
        g.setColor(new Color(0x33, 0x7A, 0xB5));
        g.setStroke(new BasicStroke(BORDER_WIDTH));
        g.drawRect(BORDER_WIDTH / 2, BORDER_WIDTH / 2, 
                   width - BORDER_WIDTH, height - BORDER_WIDTH);
        
        g.drawImage(image, BORDER_WIDTH, BORDER_WIDTH, null);
        
        g.dispose();
        
        return borderedImage;
    }

    public static byte[] toByteArray(BufferedImage image) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ImageIO.write(image, DEFAULT_FORMAT, baos);
        return baos.toByteArray();
    }

    public static String toBase64(BufferedImage image) throws IOException {
        byte[] bytes = toByteArray(image);
        return "data:image/png;base64," + Base64.getEncoder().encodeToString(bytes);
    }

    public static void saveToFile(BufferedImage image, String filePath) throws IOException {
        File file = new File(filePath);
        File parentDir = file.getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            parentDir.mkdirs();
        }
        ImageIO.write(image, DEFAULT_FORMAT, file);
    }

    public static BufferedImage generateRelayQRCode(RelayToken token, String label) throws WriterException {
        String qrContent = token.generateQRContent();
        return generateQRCodeWithLabel(qrContent, label, DEFAULT_SIZE);
    }

    public static String generateRelayQRBase64(RelayToken token) throws WriterException, IOException {
        String label = token.getTransferType() == com.distributed.common.model.TransferType.UPLOAD 
            ? "扫码继续上传" 
            : "扫码继续下载";
        BufferedImage image = generateRelayQRCode(token, label);
        return toBase64(image);
    }

    public static String generateVerificationCode() {
        return generateVerificationCode(6);
    }

    public static String generateVerificationCode(int length) {
        StringBuilder code = new StringBuilder();
        for (int i = 0; i < length; i++) {
            code.append((int) (Math.random() * 10));
        }
        return code.toString();
    }

    public static String generateTokenId() {
        return "RELAY_" + IdGenerator.generateId();
    }
}
