package service;

import io.quarkus.mailer.Mail;
import io.quarkus.mailer.Mailer;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.io.File;

@ApplicationScoped
public class EmailService {
    
    @Inject 
    Mailer mailer;

    public void send(String TO, String subject, String bodyText) {
        mailer.send(Mail.withText(TO, subject, bodyText));
    }

    public void send(String TO, String subject, String mailBody, File[] files) {
        Mail mail = Mail.withText(TO, subject, mailBody);
        for(File file : files)
            mail.addAttachment(file.getName(), file, file.getName());

        mailer.send(mail);
    }
    
    public void sendHTML(String TO, String subject, String mailBody) {
        mailer.send(Mail.withHtml(TO, subject, mailBody));
    }

    public void sendHTML(String[] TO, String subject, String mailBody) {
        Mail mail = Mail.withHtml(TO[0], subject, mailBody);
        for (int i=1; i < TO.length; i++)
            mail.addTo(TO[i]);

        mailer.send(mail);
    }

    public void sendHTML(String TO, String subject, String mailBody, File[] files) {
        Mail mail = Mail.withHtml(TO, subject, mailBody);
        for(File file : files)
            mail.addAttachment(file.getName(), file, file.getName());

        mailer.send(mail);
    }

}
